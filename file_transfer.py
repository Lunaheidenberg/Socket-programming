"""
Module TCP File Transfer đa luồng (Phụ trách: Thành viên C).
Gửi/nhận file nhị phân theo từng chunk, hiển thị progress bar và lưu vào downloads/.
"""

import os
import socket
import threading
import time
from typing import Callable, Optional, Set
from config import DOWNLOAD_DIR, CHUNK_SIZE, FILE_PORT_OFFSET, MAX_FILE_SIZE_BYTES
from chat_engine import recv_field

# Timeout đọc/ghi cho mỗi thao tác truyền nhận file (giây)
FILE_SOCKET_TIMEOUT = 10.0

# Tổng thời gian tối đa chờ các luồng truyền file dọn dẹp khi tắt ứng dụng (giây)
FILE_SHUTDOWN_TIMEOUT = 3.0


class FileTransfer:
    def __init__(self, my_tcp_port:int, download_dir: str = DOWNLOAD_DIR):
        self.file_port = my_tcp_port + FILE_PORT_OFFSET
        self.download_dir = os.path.abspath(download_dir)   # Chuẩn hoá đường dẫn tuyệt đối
        self.server_sock: Optional[socket.socket] = None
        self.is_running = False
        self.last_error: Optional[str] = None

        self.transfer_lock = threading.Lock()
        self.active_sockets: Set[socket.socket] = set()
        self.active_threads: Set[threading.Thread] = set()

        # Tự động tạo thư mục download nếu chưa tồn tại
        if not os.path.exists(self.download_dir):
            os.makedirs(self.download_dir, exist_ok=True)

        # Callback thông báo UI: cb(filename, percent, is_done, is_error)
        self.on_progress: Optional[Callable[[str, int, bool, bool], None]] = None

    @staticmethod
    def _close_socket_quietly(sock: socket.socket):
        """Ngắt đọc/ghi (đánh thức luồng đang block) rồi đóng socket an toàn."""
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            sock.close()
        except OSError:
            pass

    def start_listener(self) -> bool:
        """Khởi chạy TCP server chuyên lắng nghe kết nối file tới"""
        self.last_error = None
        try:
            self.server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.server_sock.bind(("", self.file_port))
            self.server_sock.listen(5)
            self.is_running = True

            threading.Thread(
                target=self._acceptor_loop,
                args=(self.server_sock,),
                daemon=True
            ).start()
            return True
        except (OSError, socket.error) as e:
            if self.server_sock:
                self._close_socket_quietly(self.server_sock)
                self.server_sock = None
            self.last_error = str(e)
            return False

    def stop(self):
        """Tắt server truyền file, đóng các kết nối đang chạy và chờ dọn dẹp file hỏng."""
        with self.transfer_lock:
            self.is_running = False
            server_sock = self.server_sock
            self.server_sock = None
            sockets_to_close = list(self.active_sockets)
            threads_to_join = list(self.active_threads)

        if server_sock:
            self._close_socket_quietly(server_sock)

        for sock in sockets_to_close:
            self._close_socket_quietly(sock)

        deadline = time.monotonic() + FILE_SHUTDOWN_TIMEOUT
        current_thread = threading.current_thread()
        for worker in threads_to_join:
            if worker is current_thread:
                continue
            remaining = max(0.0, deadline - time.monotonic())
            worker.join(timeout=remaining)

    def send_file_async(self, target_ip:str, target_tcp_port: int, filepath: str):
        """Khởi động luồng riêng để mở kết nối TCP mới dùng cho việc gửi file"""
        target_file_port = target_tcp_port + FILE_PORT_OFFSET
        with self.transfer_lock:
            if not self.is_running:
                return
            worker = threading.Thread(
                target=self._worker_send,
                args=(target_ip, target_file_port, filepath),
                daemon=True
            )
            self.active_threads.add(worker)
            worker.start()

    def _worker_send(self, target_ip:str, target_file_port: int, filepath: str):
        """Mở socket, gửi header và file data."""
        file_sock = None
        try:
            # Kiểm tra đường dẫn đến file (từ chối cả file không tồn tại lẫn thư mục)
            if not os.path.isfile(filepath):
                if self.is_running and self.on_progress:
                    self.on_progress(filepath, 0, False, True)
                return

            filename = os.path.basename(filepath)
            filesize = os.path.getsize(filepath)
            if filesize > MAX_FILE_SIZE_BYTES:
                if self.is_running and self.on_progress:
                    self.on_progress(filename, 0, False, True)
                return

            sent_bytes = 0
            percent = 0

            try:
                # Tạo kết nối TCP ngắn hạn để gửi file (giữ timeout cho cả connect lẫn sendall)
                file_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                file_sock.settimeout(FILE_SOCKET_TIMEOUT)

                with self.transfer_lock:
                    if not self.is_running:
                        return
                    self.active_sockets.add(file_sock)

                file_sock.connect((target_ip, target_file_port))

                # Gửi header FILE|<filename>|<filesize>|
                header = f"FILE|{filename}|{filesize}|".encode("utf-8")
                file_sock.sendall(header)

                with open(filepath, "rb") as f:
                    if filesize == 0:
                        percent = 100
                        if self.is_running and self.on_progress:
                            self.on_progress(filename, 100, True, False)
                    else:
                        last_reported_percent = 0
                        while sent_bytes < filesize:
                            if not self.is_running:
                                raise ConnectionError("Transfer aborted on shutdown.")
                            chunk = f.read(CHUNK_SIZE)
                            if not chunk:
                                break
                            file_sock.sendall(chunk)
                            sent_bytes += len(chunk)
                            percent = int((sent_bytes / filesize) * 100)
                            is_done = (sent_bytes == filesize)
                            if self.is_running and self.on_progress and (is_done or percent >= last_reported_percent + 10):
                                last_reported_percent = percent
                                self.on_progress(filename, percent, is_done, False)
            except (OSError, IOError, ConnectionResetError, TimeoutError):
                if self.is_running and self.on_progress:
                    self.on_progress(filename, percent, False, True)
        finally:
            if file_sock:
                with self.transfer_lock:
                    self.active_sockets.discard(file_sock)
                self._close_socket_quietly(file_sock)
            with self.transfer_lock:
                self.active_threads.discard(threading.current_thread())

    def _acceptor_loop(self, server_sock: socket.socket):
        """Luồng chấp nhận các kết nối gửi file từ đối phương"""
        while self.is_running:
            try:
                conn_sock, _ = server_sock.accept()
            except (OSError, socket.error):
                break

            conn_sock.settimeout(FILE_SOCKET_TIMEOUT)
            with self.transfer_lock:
                if not self.is_running:
                    self._close_socket_quietly(conn_sock)
                    break
                self.active_sockets.add(conn_sock)
                worker = threading.Thread(target=self._worker_receive, args=(conn_sock,), daemon=True)
                self.active_threads.add(worker)
                worker.start()

    def _create_unique_file(self, filename: str):
        """Tạo file mới duy nhất trong download_dir bằng chế độ 'xb' để tránh ghi đè."""
        base, ext = os.path.splitext(filename)
        for counter in range(10000):
            candidate_name = filename if counter == 0 else f"{base} ({counter}){ext}"
            candidate_path = os.path.join(self.download_dir, candidate_name)
            try:
                file_obj = open(candidate_path, "xb")
                return candidate_path, candidate_name, file_obj
            except FileExistsError:
                continue
        raise OSError("Khong the tao ten file duy nhat trong thu muc downloads.")

    def _worker_receive(self, sock: socket.socket):
        """Đọc header file và lưu file nhị phân vào thư mục downloads/."""
        save_path = ""
        display_name = "File_Transfer"
        is_success = False

        # Đọc header file
        try:
            tag_bytes = recv_field(sock, 4)
            if tag_bytes.decode("utf-8") != "FILE":
                return

            filename_bytes = recv_field(sock, 255)
            filesize_bytes = recv_field(sock, 20)

            filename = filename_bytes.decode("utf-8", errors="ignore")
            if filename:
                display_name = filename
            filesize = int(filesize_bytes.decode("utf-8"))

            # Anti Path Traversal & Sanity Checks
            if (
                not filename
                or filename in (".", "..")
                or "/" in filename
                or "\\" in filename
                or filesize < 0
                or filesize > MAX_FILE_SIZE_BYTES
            ):
                raise ValueError("Invalid filename or filesize")

            if not self.is_running:
                raise ConnectionError("Transfer aborted on shutdown.")

            save_path, saved_name, file_obj = self._create_unique_file(filename)
            display_name = saved_name
            received_bytes = 0

            with file_obj as f:
                last_reported_percent = 0
                while received_bytes < filesize:
                    if not self.is_running:
                        raise ConnectionError("Transfer aborted on shutdown.")
                    remain = filesize - received_bytes
                    read_len = min(remain, CHUNK_SIZE)
                    chunk = sock.recv(read_len)
                    if not chunk:
                        raise ConnectionError("Ket noi bi dut quang khi nhan file.")
                    f.write(chunk)
                    received_bytes += len(chunk)
                    percent = int((received_bytes / filesize) * 100)
                    is_done = (received_bytes == filesize)
                    if self.is_running and self.on_progress and (is_done or percent >= last_reported_percent + 10):
                        last_reported_percent = percent
                        self.on_progress(saved_name, percent, is_done, False)

            # Kiểm tra toàn vẹn dung lượng file
            if os.path.getsize(save_path) != filesize:
                raise IOError("Kich thuoc file nhan duoc khong khop voi header.")

            is_success = True
            if filesize == 0 and self.is_running and self.on_progress:
                self.on_progress(saved_name, 100, True, False)

        except (OSError, IOError, ConnectionError, ValueError):
            if save_path and os.path.exists(save_path) and not is_success:
                try:
                    os.remove(save_path)  # Xóa file hỏng nếu truyền lỗi hoặc tắt ứng dụng
                except OSError:
                    pass
            if self.is_running and self.on_progress:
                self.on_progress(display_name, 0, False, True)

        finally:
            with self.transfer_lock:
                self.active_sockets.discard(sock)
                self.active_threads.discard(threading.current_thread())
            self._close_socket_quietly(sock)