import heapq
import json
from router import Router
from packet import Packet


class LSrouter(Router):
    def __init__(self, addr, heartbeat_time):
        Router.__init__(self, addr)
        self.heartbeat_time = heartbeat_time
        self.tg_cuoi = 0

        self.hang_xom = {}
        self.cong_hx = {}
        self.lsdb = {}
        self.bang_ct = {}
        self.stt = 0

        self.lsdb[self.addr] = (self.stt, {})

    def _update_own_ls(self):
        self.stt += 1
        links = {nut_ke: cost for nut_ke, cost in self.hang_xom.values()}
        self.lsdb[self.addr] = (self.stt, links)

    def _compute_forwarding_table(self):
        self.bang_ct = {}
        pq = [(0, self.addr, None)]
        da_duyet = set()

        while pq:
            dist, node, buoc_dau = heapq.heappop(pq)
            if node in da_duyet:
                continue
            da_duyet.add(node)

            if node != self.addr and buoc_dau in self.cong_hx:
                self.bang_ct[node] = self.cong_hx[buoc_dau]

            if node in self.lsdb:
                _, links = self.lsdb[node]
                for nbr, cost in links.items():
                    if nbr not in da_duyet:
                        buoc_dau_moi = nbr if node == self.addr else buoc_dau
                        heapq.heappush(pq, (dist + cost, nbr, buoc_dau_moi))

    def _broadcast_own_ls(self):
        stt, links = self.lsdb[self.addr]
        noi_dung = json.dumps({"seq_num": stt, "links": links})
        for port, (nut_ke, _) in self.hang_xom.items():
            goi_tin = Packet(Packet.ROUTING, self.addr, nut_ke, content=noi_dung)
            self.send(port, goi_tin)

    def handle_packet(self, port, packet):
        if packet.kind == Packet.TRACEROUTE:
            if packet.dst_addr in self.bang_ct:
                cong_ra = self.bang_ct[packet.dst_addr]
                self.send(cong_ra, packet)
        else:
            data = json.loads(packet.content)
            stt = data["seq_num"]
            links = data["links"]
            src = packet.src_addr

            if src not in self.lsdb or stt > self.lsdb[src][0]:
                links_cu = self.lsdb[src][1] if src in self.lsdb else None
                self.lsdb[src] = (stt, links)
                if links != links_cu:
                    self._compute_forwarding_table()

                for cong_hx, (nut_ke, _) in self.hang_xom.items():
                    if cong_hx != port:
                        goi_tiep = Packet(
                            Packet.ROUTING, src, nut_ke, content=packet.content
                        )
                        self.send(cong_hx, goi_tiep)

    def handle_new_link(self, port, endpoint, cost):
        self.hang_xom[port] = (endpoint, cost)
        self.cong_hx[endpoint] = port
        self._update_own_ls()
        self._compute_forwarding_table()
        self._broadcast_own_ls()

    def handle_remove_link(self, port):
        if port in self.hang_xom:
            nut_ke, _ = self.hang_xom.pop(port)
            self.cong_hx.pop(nut_ke, None)
            self._update_own_ls()
            self._compute_forwarding_table()
            self._broadcast_own_ls()

    def handle_time(self, time_ms):
        if time_ms - self.tg_cuoi >= self.heartbeat_time:
            self.tg_cuoi = time_ms
            self._update_own_ls()
            self._broadcast_own_ls()

    def __repr__(self):
        return f"LSrouter(addr={self.addr}, ft={self.bang_ct})"
