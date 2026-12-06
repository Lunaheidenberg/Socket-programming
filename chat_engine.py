"""
Module TCP P2P Chat & Framing (Phụ trách: Thành viên A).
Xử lý kết nối TCP, nhận diện tin nhắn framing, quản lý unread count.
"""

import socket
import threading
from typing import Optional, Dict, List, Callable
from peer_manager import PeerInfo
from config import MAX_USERNAME_STR_LEN, MAX_USERNAME_BYTES, MAX_MESSAGE_BYTES


def recv_exact(sock: socket.socket, total_bytes: int) -> Optional[bytes]:
    """Helper đọc đủ chính xác số bytes từ TCP stream."""
    buffer = bytearray()
    while len(buffer) < total_bytes:
        try:
            packet = sock.recv(total_bytes - len(buffer))
            if not packet:
                return None
            buffer.extend(packet)
        except (ConnectionResetError, ConnectionRefusedError, BrokenPipeError, TimeoutError, OSError):
            """
            Chỉ bắt những lỗi liên quan đến đứt mạng hoặc đóng kết nối và trả về None, 
            những lỗi khác sẽ khiến chương trình crash và in thông báo ra màn hình.
            """
            return None
    return bytes(buffer)

def recv_field(sock: socket.socket, max_bytes: int) -> bytes:
    data = bytearray()

    while True:
        try:
            ch = sock.recv(1)

            if not ch:
                raise ConnectionError("Connection closed during header")

            if ch == b"|":
                return bytes(data)

            data.extend(ch)

            if len(data) > max_bytes:
                raise ValueError("Field exceeded max allowed size")
        except (ConnectionResetError, BrokenPipeError, TimeoutError) as e:
            raise ConnectionError(f"Network error while reading field: {e}")

class ChatEngine:
    def __init__(self, my_tcp_port: int, my_username: str):
        self.tcp_port = my_tcp_port
        self.my_username = my_username

        self.server_sock: Optional[socket.socket] = None
        self.is_running = False
        self.last_error: Optional[str] = None

        self.current_partner: Optional[PeerInfo] = None
        self.current_sock: Optional[socket.socket] = None
        self.connections: Dict[str, socket.socket] = {}  # Key: "ip:tcp_port" -> socket
        self.conn_lock = threading.Lock()
        self.send_lock = threading.Lock()

        # Lưu trữ tin nhắn chưa đọc: "ip:tcp_port" -> list[str]
        self.unread_messages: Dict[str, List[str]] = {}
        self.unread_lock = threading.Lock()

        # Callbacks giao diện
        self.on_message_received: Optional[Callable[[str, str, bool], None]] = None  # (sender, text, is_current)
        self.on_unread_notification: Optional[Callable[[str, int], None]] = None   # (sender, count)
        self.on_partner_disconnected: Optional[Callable[[str], None]] = None       # (partner_name)

    def start(self) -> bool:
        """Khởi động TCP Server để chờ kết nối đến từ các peer khác."""
        self.last_error = None
        try:
            self.server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.server_sock.bind(("", self.tcp_port))
            self.server_sock.listen(5)
            self.is_running = True

            threading.Thread(target=self._acceptor_loop, daemon=True).start()
            return True
        except (OSError, socket.error) as e:
            if self.server_sock:
                try:
                    self.server_sock.close()
                except OSError:
                    pass
                self.server_sock = None
            self.last_error = str(e)
            return False

    @staticmethod
    def _peer_key(peer: PeerInfo) -> str:
        return f"{peer.ip}:{peer.tcp_port}"

    def stop(self):
        """Đóng toàn bộ kết nối và tắt server."""
        self.is_running = False
        self.leave_current_chat()
        with self.conn_lock:
            for sock in list(self.connections.values()):
                try:
                    sock.close()
                except OSError:
                    pass
            self.connections.clear()
        if self.server_sock:
            try:
                self.server_sock.close()
            except OSError:
                pass

    def connect_to_peer(self, peer: PeerInfo) -> bool:
        """Chủ động mở kết nối TCP tới một peer khi gõ /chat (hoặc chuyển sang kết nối có sẵn)."""
        peer_key = self._peer_key(peer)

        # Tái sử dụng kết nối TCP đang mở sẵn với peer này nếu có (giữ các kết nối khác ở nền)
        with self.conn_lock:
            existing_sock = self.connections.get(peer_key)
            if existing_sock is not None:
                self.current_sock = existing_sock
                self.current_partner = peer
                return True

        sock = None
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(5.0)    # Tránh treo vô hạn khi connect
            sock.connect((peer.ip, peer.tcp_port))
            sock.settimeout(None)   # Reset về blocking mode

            id_packet = f"ID|{self.my_username}|{self.tcp_port}\n".encode("utf-8")
            sock.sendall(id_packet)

            old_sock = None
            with self.conn_lock:
                old_sock = self.connections.get(peer_key)
                self.connections[peer_key] = sock
                self.current_sock = sock
                self.current_partner = peer

            if old_sock is not None and old_sock is not sock:
                try:
                    old_sock.close()
                except OSError:
                    pass

            # Tạo luồng lắng nghe tin nhắn từ peer này
            threading.Thread(target=self._receiver_loop, args=(sock, peer), daemon=True).start()
            return True
        except (ConnectionRefusedError, TimeoutError, OSError):
            if sock:
                try:
                    sock.close()
                except OSError:
                    pass
            return False

    def leave_current_chat(self):
        """Đóng phiên chat hiện tại và gửi cờ BYE|."""
        sock = None
        with self.conn_lock:
            if self.current_sock:
                sock = self.current_sock
                if self.current_partner is not None:
                    peer_key = self._peer_key(self.current_partner)
                    if self.connections.get(peer_key) is sock:
                        del self.connections[peer_key]
                self.current_sock = None
                self.current_partner = None

        if sock:
            with self.send_lock:
                try:
                    sock.sendall(b"BYE|\n")
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass
                finally:
                    try:
                        sock.close()
                    except OSError:
                        pass

    def send_message(self, text: str) -> bool:
        """Gửi tin nhắn định dạng framing MSG|<length>|<text>."""
        payload = text.encode("utf-8")
        packet = f"MSG|{len(payload)}|".encode("utf-8") + payload

        with self.conn_lock:
            sock = self.current_sock

        if not sock:
            return False

        with self.send_lock:
            try:
                sock.sendall(packet)
                return True
            except (BrokenPipeError, ConnectionResetError, OSError):
                return False

    def switch_chat_partner(self, peer: PeerInfo) -> List[str]:
        """Chuyển ngữ cảnh chat và lấy toàn bộ tin nhắn chưa đọc từ peer này."""
        peer_key = self._peer_key(peer)
        with self.unread_lock:
            return self.unread_messages.pop(peer_key, [])

    def get_current_partner(self) -> Optional[PeerInfo]:
        """Lấy thông tin peer đang chat hiện tại (Thread-safe)."""
        with self.conn_lock:
            if self.current_sock is None:
                return None
            return self.current_partner

    def _acceptor_loop(self):
        """Luồng chấp nhận kết nối TCP từ các peer khác (Inbound)."""
        while self.is_running:
            try:
                conn_sock, (client_ip, _) = self.server_sock.accept()
                peer_dummy = PeerInfo("Unknown", client_ip, 0)
                threading.Thread(target=self._receiver_loop, args=(conn_sock, peer_dummy), daemon=True).start()
            except (OSError, socket.error):
                break

    def _receiver_loop(self, sock: socket.socket, peer: PeerInfo):
        """Luồng giải mã framing TCP stream liên tục."""
        try:
            while self.is_running:
                # Đọc phần loại gói tin trước ký tự '|' (tối đa 8 bytes)
                tag_bytes = recv_field(sock, 8)
                tag_str = tag_bytes.decode("utf-8", errors="ignore")
                if tag_str == "ID":
                    username_bytes = recv_field(sock, MAX_USERNAME_BYTES)
                    username = username_bytes.decode("utf-8")
                    if not username or len(username) > MAX_USERNAME_STR_LEN:
                        return

                    port_bytes = bytearray()
                    while True:
                        ch = sock.recv(1)
                        if not ch:
                            return
                        if ch == b"\n":
                            break
                        port_bytes.extend(ch)
                        if len(port_bytes) > 5:
                            return

                    tcp_port = int(port_bytes.decode("utf-8"))
                    if tcp_port < 1 or tcp_port > 65535:
                        return

                    peer.username = username
                    peer.tcp_port = tcp_port

                    peer_key = self._peer_key(peer)
                    old_sock = None
                    with self.conn_lock:
                        old_sock = self.connections.get(peer_key)
                        self.connections[peer_key] = sock
                    if old_sock is not None and old_sock is not sock:
                        try:
                            old_sock.close()
                        except OSError:
                            pass


                
                elif tag_str == "MSG":
                    # Đọc length (tối đa 10 bytes) và kiểm tra giới hạn hợp lệ
                    len_bytes = recv_field(sock, 10)
                    length = int(len_bytes.decode("utf-8"))
                    if length < 0 or length > MAX_MESSAGE_BYTES:
                        raise ValueError("Invalid message length")

                    # Đọc chính xác nội dung tin nhắn
                    payload_bytes = recv_exact(sock, length)
                    if payload_bytes is None:
                        return
                    msg_text = payload_bytes.decode("utf-8", errors="ignore")

                    current_partner = self.get_current_partner()
                    is_current = (
                        current_partner is not None
                        and current_partner.ip == peer.ip
                        and current_partner.tcp_port == peer.tcp_port
                    )
                    if is_current:
                        if self.on_message_received:
                            self.on_message_received(peer.username, msg_text, True)
                    else:
                        # Lưu vào unread theo khóa duy nhất "ip:tcp_port"
                        peer_key = self._peer_key(peer)
                        with self.unread_lock:
                            self.unread_messages.setdefault(peer_key, []).append(msg_text)
                            unread_count = len(self.unread_messages[peer_key])
                        if self.on_unread_notification:
                            self.on_unread_notification(peer.username, unread_count)

                elif tag_str == "BYE":
                    break
                else:
                    break
        except (ConnectionResetError, BrokenPipeError, ValueError, OSError):
            pass
        finally:
            peer_key = self._peer_key(peer)
            disconnected_partner: Optional[str] = None
            with self.conn_lock:
                if self.connections.get(peer_key) is sock:
                    del self.connections[peer_key]
                if self.current_sock is sock:
                    disconnected_partner = (
                        self.current_partner.username
                        if self.current_partner is not None
                        else peer.username
                    )
                    self.current_sock = None
                    self.current_partner = None
            try:
                sock.close()
            except OSError:
                pass
            if disconnected_partner and self.is_running and self.on_partner_disconnected:
                self.on_partner_disconnected(disconnected_partner)
