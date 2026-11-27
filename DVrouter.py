import json
from router import Router
from packet import Packet


class DVrouter(Router):
    VO_CUC = 16

    def __init__(self, addr, heartbeat_time):
        Router.__init__(self, addr)
        self.heartbeat_time = heartbeat_time
        self.tg_cuoi = 0

        self.hang_xom = {}
        self.dv_hx = {}
        self.dv = {self.addr: 0}
        self.bang_ct = {}
        self.buoc_ke = {}

    def _recompute_dv(self):
        dv_moi = {self.addr: 0}
        bang_ct_moi = {}
        buoc_ke_moi = {}

        ds_dich = set()
        for _, (nbr, _) in self.hang_xom.items():
            ds_dich.add(nbr)
            if nbr in self.dv_hx:
                ds_dich.update(self.dv_hx[nbr].keys())
        ds_dich.discard(self.addr)

        for dst in ds_dich:
            cost_min = self.VO_CUC
            port_tot = None
            nbr_tot = None

            for port, (nbr, cost_kenh) in self.hang_xom.items():
                if dst == nbr:
                    cost = cost_kenh
                elif nbr in self.dv_hx and dst in self.dv_hx[nbr]:
                    cost = cost_kenh + self.dv_hx[nbr][dst]
                else:
                    continue

                if cost < cost_min:
                    cost_min = cost
                    port_tot = port
                    nbr_tot = nbr

            if cost_min < self.VO_CUC:
                dv_moi[dst] = cost_min
                bang_ct_moi[dst] = port_tot
                buoc_ke_moi[dst] = nbr_tot

        da_doi = (
            (dv_moi != self.dv)
            or (bang_ct_moi != self.bang_ct)
            or (buoc_ke_moi != self.buoc_ke)
        )
        self.dv = dv_moi
        self.bang_ct = bang_ct_moi
        self.buoc_ke = buoc_ke_moi
        return da_doi

    def _broadcast_dv(self):
        for port, (nbr, _) in self.hang_xom.items():
            dv_doc = {}
            for dst, cost in self.dv.items():
                if self.buoc_ke.get(dst) == nbr and dst != nbr:
                    dv_doc[dst] = self.VO_CUC
                else:
                    dv_doc[dst] = cost

            noi_dung = json.dumps(dv_doc)
            goi_tin = Packet(Packet.ROUTING, self.addr, nbr, content=noi_dung)
            self.send(port, goi_tin)

    def handle_packet(self, port, packet):
        if packet.kind == Packet.TRACEROUTE:
            if packet.dst_addr in self.bang_ct:
                cong_ra = self.bang_ct[packet.dst_addr]
                self.send(cong_ra, packet)
        else:
            if port not in self.hang_xom or self.hang_xom[port][0] != packet.src_addr:
                return

            dv_nhan = json.loads(packet.content)
            src = packet.src_addr

            if self.dv_hx.get(src) != dv_nhan:
                self.dv_hx[src] = dv_nhan
                if self._recompute_dv():
                    self._broadcast_dv()

    def handle_new_link(self, port, endpoint, cost):
        self.hang_xom[port] = (endpoint, cost)
        self._recompute_dv()
        self._broadcast_dv()

    def handle_remove_link(self, port):
        if port in self.hang_xom:
            nut_ke, _ = self.hang_xom.pop(port)
            self.dv_hx.pop(nut_ke, None)
            if self._recompute_dv():
                self._broadcast_dv()

    def handle_time(self, time_ms):
        if time_ms - self.tg_cuoi >= self.heartbeat_time:
            self.tg_cuoi = time_ms
            self._broadcast_dv()

    def __repr__(self):
        return f"DVrouter(addr={self.addr}, dv={self.dv})"