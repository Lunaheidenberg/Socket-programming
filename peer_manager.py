"""
Module UDP Peer Discovery & Heartbeat (Phụ trách: Thành viên B).
Quản lý gửi presence, lắng nghe trên port 9999 và theo dõi danh sách online/offline.
"""

import ipaddress
import psutil
import socket
import time
import threading
from typing import Dict, List, Optional, Callable, Set
from config import DEFAULT_DISCOVERY_PORT, DISCOVERY_INTERVAL, PEER_TIMEOUT

def get_ipv4_broadcast_address() -> Set[str]:
    broadcast_ips: Set[str] = set()
    saw_up_lan_ipv4 = False

    try:
        # 1. Truy vấn thông tin và trạng thái (UP/DOWN) của tất cả giao diện mạng
        interfaces = psutil.net_if_addrs()
        stats = psutil.net_if_stats()

        # 2. Duyệt các giao diện đang bật (UP) để tính địa chỉ broadcast của từng subnet
        for interface_name, addresses in interfaces.items():
            if interface_name in stats and not stats[interface_name].isup:
                continue

            for addr in addresses:
                if addr.family == socket.AF_INET:
                    ip = addr.address
                    netmask = addr.netmask

                    # Bỏ qua loopback và APIPA (169.254.x.x)
                    if ip.startswith("127.") or ip.startswith("169.254."):
                        continue

                    saw_up_lan_ipv4 = True
                    if not netmask:
                        continue

                    try:
                        network = ipaddress.IPv4Network(f"{ip}/{netmask}", strict=False)
                        broadcast_ips.add(str(network.broadcast_address))
                    except ValueError:
                        pass
    except Exception:
        # Không truy vấn được interface -> chưa rõ online hay offline, dùng cả hai fallback
        return {"255.255.255.255", "127.255.255.255"}

    if broadcast_ips:
        return broadcast_ips

    if saw_up_lan_ipv4:
        # Có giao diện LAN đang bật nhưng thiếu netmask hợp lệ -> dùng limited broadcast
        return {"255.255.255.255"}

    # Máy offline (không có giao diện LAN/Wi-Fi đang bật) -> dùng loopback broadcast
    return {"127.255.255.255"}


def get_local_ipv4_addresses() -> Set[str]:
    """Lấy tập hợp tất cả địa chỉ IPv4 của máy hiện tại."""
    local_ips = {"127.0.0.1"}
    try:
        for addresses in psutil.net_if_addrs().values():
            for addr in addresses:
                if addr.family == socket.AF_INET:
                    local_ips.add(addr.address)
    except Exception:
        pass
    return local_ips

class PeerInfo:
    """Thông tin đại diện cho một peer trên mạng LAN."""
    def __init__(self, username: str, ip: str, tcp_port: int, status: str = "online"):
        self.username = username
        self.ip = ip
        self.tcp_port = tcp_port
        self.status = status
        self.last_seen = time.time()

    def __repr__(self):
        return f"<Peer {self.username} ({self.ip}:{self.tcp_port}) - {self.status}>"


class PeerManager:
    def __init__(self, username: str, tcp_port: int, discovery_port: int = DEFAULT_DISCOVERY_PORT):
        self.my_username = username
        self.my_tcp_port = tcp_port
        self.discovery_port = discovery_port
        self.my_status = "online"

        self.peers: Dict[str, PeerInfo] = {}  # Key: "ip:tcp_port"
        self.lock = threading.Lock()
        self.is_running = False
        self.listener_sock: Optional[socket.socket] = None
        self.last_error: Optional[str] = None
        self._broadcast_event = threading.Event()

        # Callback khi có peer mới online hoặc offline: cb(peer_info, is_online: bool)
        self.on_peer_change: Optional[Callable[[PeerInfo, bool], None]] = None

    def start(self) -> bool:
        """Khởi động luồng UDP broadcast, listener và luồng timeout check."""
        self.last_error = None
        sock = None
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                # SO_REUSEPORT trên một số nền tảng hỗ trợ
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            except (AttributeError, OSError):
                pass

            sock.bind(("", self.discovery_port))
            sock.settimeout(1.0)
        except (OSError, socket.error) as e:
            if sock:
                try:
                    sock.close()
                except OSError:
                    pass
            self.listener_sock = None
            self.last_error = str(e)
            return False

        self.listener_sock = sock
        self.is_running = True
        self._broadcast_event.clear()

        # Luồng gửi broadcast
        threading.Thread(target=self._broadcaster_loop, daemon=True).start()
        # Luồng nhận broadcast
        threading.Thread(target=self._listener_loop, args=(sock,), daemon=True).start()
        # Luồng kiểm tra timeout 10 giây
        threading.Thread(target=self._timeout_checker_loop, daemon=True).start()
        return True

    def stop(self):
        """Dừng hoạt động của module và đóng UDP listener socket."""
        self.is_running = False
        self._broadcast_event.set()
        if self.listener_sock:
            try:
                self.listener_sock.close()
            except OSError:
                pass
            self.listener_sock = None

    def set_status(self, new_status: str):
        """Cập nhật trạng thái người dùng (online / away) và phát broadcast ngay."""
        if new_status in ["online", "away"]:
            self.my_status = new_status
            self._broadcast_event.set()

    def get_online_peers(self) -> List[PeerInfo]:
        """Lấy danh sách các peers hiện đang online (Thread-safe)."""
        with self.lock:
            return list(self.peers.values())

    def find_peer(self, identifier: str) -> Optional[PeerInfo]:
        """Tìm peer theo số thứ tự (index bắt đầu từ 1) hoặc tên người dùng."""
        with self.lock:
            peer_list = list(self.peers.values())
            if identifier.isdigit():
                idx = int(identifier) - 1
                if 0 <= idx < len(peer_list):
                    return peer_list[idx]
            for peer in peer_list:
                if peer.username == identifier:
                    return peer
        return None

    def _broadcaster_loop(self):
        """Gửi gói tin HELLO|<name>|<tcp_port>|<status> mỗi 3 giây."""
        sock = None
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)

            while self.is_running:
                # Xóa cờ trước khi đọc trạng thái để không bỏ lỡ cập nhật mới
                self._broadcast_event.clear()

                # Format: HELLO|<name>|<tcp_port>|<status>
                message = f"HELLO|{self.my_username}|{self.my_tcp_port}|{self.my_status}".encode("utf-8")

                # Lấy danh sách địa chỉ broadcast cần gửi
                broadcast_ips = get_ipv4_broadcast_address()

                # Gửi gói tin UDP đến từng địa chỉ broadcast
                for broadcast_ip in broadcast_ips:
                    try:
                        sock.sendto(message, (broadcast_ip, self.discovery_port))
                    except Exception:
                        pass

                # Chờ 3 giây cho nhịp heartbeat kế tiếp, hoặc thức dậy ngay khi có sự kiện
                self._broadcast_event.wait(timeout=DISCOVERY_INTERVAL)
        except OSError:
            pass
        finally:
            if sock:
                try:
                    sock.close()
                except OSError:
                    pass

    def _listener_loop(self, sock: socket.socket):
        """Lắng nghe gói broadcast UDP trên port 9999."""
        try:
            while self.is_running:
                try:
                    data, (sender_ip, _) = sock.recvfrom(1024)
                    text = data.decode("utf-8", errors="ignore").strip()
                    self._parse_presence(text, sender_ip)
                except socket.timeout:
                    continue
                except (OSError, socket.error):
                    break
        finally:
            if self.listener_sock is sock:
                self.listener_sock = None
            try:
                sock.close()
            except OSError:
                pass

    def _parse_presence(self, message: str, sender_ip: str):
        """Phân tích dữ liệu gói HELLO và cập nhật trạng thái peer."""
        parts = message.split("|")
        if len(parts) != 4 or parts[0] != "HELLO":
            return

        username, tcp_port_str, status = parts[1], parts[2], parts[3]
        try:
            tcp_port = int(tcp_port_str)
        except ValueError:
            return

        # Không tự nhận chính mình (cùng IP cục bộ và cùng cổng TCP)
        if tcp_port == self.my_tcp_port and sender_ip in get_local_ipv4_addresses():
            return

        peer_key = f"{sender_ip}:{tcp_port}"
        new_peer = None
        with self.lock:
            if peer_key not in self.peers:
                new_peer = PeerInfo(username, sender_ip, tcp_port, status)
                self.peers[peer_key] = new_peer
            else:
                peer = self.peers[peer_key]
                peer.username = username
                peer.status = status
                peer.last_seen = time.time()

        if new_peer is not None and self.on_peer_change:
            self.on_peer_change(new_peer, True)

    def _timeout_checker_loop(self):
        """Kiểm tra và xóa peer không gửi tin quá 10 giây."""
        while self.is_running:
            time.sleep(2)
            now = time.time()
            to_remove = []
            removed_peers = []

            with self.lock:
                for key, peer in self.peers.items():
                    if now - peer.last_seen > PEER_TIMEOUT:
                        to_remove.append(key)

                for key in to_remove:
                    removed_peers.append(self.peers.pop(key))

            if self.on_peer_change:
                for peer in removed_peers:
                    self.on_peer_change(peer, False)
