import copy
import json
import tempfile
import time
import unittest
import uuid
from pathlib import Path

from rdma_fabric import discover,load_operator_inventory,plan_group,SCHEMA


def put(path,value):
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(str(value))


def observation(node,start,count,now,transport="infiniband",source="synthetic_fixture"):
    nic={"name":"eth0","pci_bdf":"0000:01:00.0","numa_node":0,"operstate":"up","speed_mbps":200000,"mtu":9000,"carrier":1}
    p={"id":"mlx5_0/1","hca":"mlx5_0","port":1,"link_layer":"InfiniBand" if transport=="infiniband" else "Ethernet",
       "state":"4: ACTIVE","physical_state":"5: LinkUp","rate_gbps":200,
       "pci_bdf":"0000:01:00.0","numa_node":0,"netdevs":["eth0"],"valid_gid_count":1,
       "rocev2_up_netdevs":["eth0"] if transport=="rocev2" else [],"local_transport":transport,"local_capable":True}
    g=[dict(gpu_uuid="GPU-"+str(uuid.UUID(int=i+1)),pci_bdf=f"0000:{i%100:02x}:00.0",
            numa_node=i%2,model="NVIDIA A100",memory_mib=40960) for i in range(start,start+count)]
    out={"schema":SCHEMA,"source":source,"observed_at":now,"node":node,"nics":[nic],"ports":[p],"gpus":g,
         "tools":{"rdma":{"status":"observed","link_records":1},"nvidia_smi":"observed"},
         "warnings":[],"rdma_data_path_verified":False,"peer_connectivity_verified":False,"gpudirect_verified":False}
    slots=[dict(gpu_uuid=x["gpu_uuid"],node=node,state="ready",profile="llm",trust_domain="org-a") for x in g]
    approved={"node":node,"port":p["id"],"fabric_id":"fabric-a","transport":transport,"approved":True}
    return out,approved,slots


def scenario(n=2,per_node=2,transport="infiniband",source="synthetic_fixture",now=None):
    now=time.time() if now is None else now
    reports=[];approvals=[];slots=[]
    for i in range(n):
        a,b,c=observation(f"n{i}",i*per_node,per_node,now,transport,source)
        reports.append(a);approvals.append(b);slots.extend(c)
    req={"gpus":n*per_node,"profile":"llm","trust_domain":"org-a","transport":transport,"fabric_id":"fabric-a",
         "min_nodes":n,"max_nodes":n,"min_rate_gbps":100}
    return reports,approvals,slots,req


class FabricTests(unittest.TestCase):
    def test_read_only_sysfs_ib_roce_fixture_and_zero_gid(self):
        with tempfile.TemporaryDirectory() as d:
            r=Path(d)
            for i in range(2):
                pci=r/f"devices/0000:0{i+1}:00.0";pci.mkdir(parents=True)
                put(pci/"numa_node",i)
                nic=r/f"class/net/eth{i}";nic.mkdir(parents=True)
                (nic/"device").symlink_to(pci)
                for k,v in {"operstate":"up","speed":200000,"mtu":9000,"carrier":1}.items():put(nic/k,v)
                hca=r/f"class/infiniband/mlx5_{i}";hca.mkdir(parents=True)
                (hca/"device").symlink_to(pci)
                p=hca/"ports/1"
                for k,v in {"state":"4: ACTIVE","phys_state":"5: LinkUp","rate":"200 Gb/sec (4X HDR)",
                            "link_layer":"InfiniBand" if i==0 else "Ethernet"}.items():put(p/k,v)
                put(p/"gids/0","fe80:0000:0000:0000:1111:2222:3333:4444")
                put(p/"gid_attrs/types/0","IB/RoCE v1" if i==0 else "RoCE v2")
                put(p/"gid_attrs/ndevs/0",f"eth{i}")
            with self.assertRaises(ValueError):discover("n",r)
            x=discover("n",r,fixture=True)
            self.assertEqual([p["local_transport"] for p in x["ports"]],["infiniband","rocev2"])
            self.assertTrue(all(p["local_capable"] for p in x["ports"]))
            self.assertEqual([p["numa_node"] for p in x["ports"]],[0,1])
            self.assertNotIn("1111:2222",json.dumps(x))
            self.assertFalse(x["rdma_data_path_verified"])
            put(r/"class/infiniband/mlx5_1/ports/1/gids/0","::")
            self.assertFalse(discover("n",r,fixture=True)["ports"][1]["local_capable"])
            put(r/"class/infiniband/mlx5_1/ports/1/gids/0","fe80::1")
            put(r/"class/net/eth1/carrier",0)
            self.assertFalse(discover("n",r,fixture=True)["ports"][1]["local_capable"])

    def test_cross_node_group_128_logical_gpus(self):
        for n in (1,2,4,8,16):
            a,b,c,d=scenario(n,8)
            r=plan_group(a,b,c,d)
            self.assertTrue(r["feasible_local_topology"])
            self.assertEqual(len(r["placements"]),8*n)
            self.assertEqual(len(r["selected_node_gpu_counts"]),n)
            self.assertEqual(len({x["gpu_uuid"] for x in r["placements"]}),8*n)
            self.assertFalse(r["distributed_execution_supported"])
            self.assertFalse(r["rdma_data_path_verified"])

    def test_transport_fabric_and_numa_fail_closed(self):
        a,b,c,d=scenario()
        b[1]["fabric_id"]="other"
        self.assertFalse(plan_group(a,b,c,d)["feasible_local_topology"])
        b[1]["fabric_id"]="fabric-a";a[1]["ports"][0]["local_capable"]=False
        self.assertFalse(plan_group(a,b,c,d)["feasible_local_topology"])
        a[1]["ports"][0]["local_capable"]=True
        d["require_same_numa"]=True
        self.assertFalse(plan_group(a,b,c,d)["feasible_local_topology"])
        d["gpus"]=2
        r=plan_group(a,b,c,d)
        self.assertTrue(r["feasible_local_topology"])
        self.assertTrue(all(p["same_numa"] for p in r["placements"]))
        d["require_same_numa"]=False;d["min_rate_gbps"]=400
        self.assertFalse(plan_group(a,b,c,d)["feasible_local_topology"])

    def test_approval_and_slot_identity_staleness(self):
        a,b,c,d=scenario()
        stale=copy.deepcopy(a);stale[0]["observed_at"]-=1000
        with self.assertRaises(ValueError):plan_group(stale,b,c,d)
        with self.assertRaises(ValueError):plan_group(a,b+b[:1],c,d)
        bad=copy.deepcopy(c);bad[1]["gpu_uuid"]=bad[0]["gpu_uuid"]
        with self.assertRaises(ValueError):plan_group(a,b,bad,d)
        bad=copy.deepcopy(c);bad[0]["trust_domain"]="other"
        r=plan_group(a,b,bad,d)
        self.assertFalse(r["feasible_local_topology"])
        self.assertEqual(r["rejected"]["unavailable_or_profile_trust_mismatch"],1)

    def test_k8s_advertised_capacity_gate_and_advisory(self):
        a,b,c,d=scenario()
        key="rdma.example.com/hca";d["rdma_resource"]=key
        def node(name,rdma,gpu):
            return {"metadata":{"name":name,"labels":{"kubernetes.io/hostname":"actual-"+name}},
                    "status":{"allocatable":{key:str(rdma),"nvidia.com/gpu":str(gpu)},"conditions":[{"type":"Ready","status":"True"}]}}
        nodes={"items":[node("n0",1,2),node("n1",1,2)]}
        r=plan_group(a,b,c,d,kubernetes_nodes=nodes)
        self.assertTrue(r["feasible_local_topology"])
        self.assertEqual(r["kubernetes_advisory"][0]["node_selector"],{"kubernetes.io/hostname":"actual-n0"})
        self.assertEqual(r["kubernetes_advisory"][0]["container_resources"]["limits"],{key:"1","nvidia.com/gpu":"2"})
        nodes["items"][1]["status"]["allocatable"][key]="0"
        self.assertFalse(plan_group(a,b,c,d,kubernetes_nodes=nodes)["feasible_local_topology"])
        nodes["items"][1]["status"]["allocatable"][key]="1"
        nodes["items"][1]["status"]["allocatable"]["nvidia.com/gpu"]="1"
        self.assertFalse(plan_group(a,b,c,d,kubernetes_nodes=nodes)["feasible_local_topology"])

    def test_operator_file_fail_closed(self):
        a,b,c,d=scenario(source="operator_independent_linux")
        with tempfile.TemporaryDirectory() as td:
            p=Path(td)/"inventory.json"
            def save(x):p.write_text(json.dumps(x))
            data={"inventories":a,"approvals":b}
            save(data);self.assertEqual(load_operator_inventory(p),data)
            bad=copy.deepcopy(data);bad["inventories"][0]["source"]="synthetic_fixture"
            save(bad)
            with self.assertRaises(ValueError):load_operator_inventory(p)
            bad=copy.deepcopy(data);bad["inventories"][0]["ports"][0]["state"]="1: DOWN"
            save(bad)
            with self.assertRaises(ValueError):load_operator_inventory(p)
            bad=copy.deepcopy(data);bad["approvals"][0]["port"]="nonexistent/1"
            save(bad)
            with self.assertRaises(ValueError):load_operator_inventory(p)
            p.write_text('{"inventories":[],"inventories":[],"approvals":[]}')
            with self.assertRaises(ValueError):load_operator_inventory(p)
            p.unlink()
            with self.assertRaises(ValueError):load_operator_inventory(p)

    def test_tcp_no_rdma_claim_and_empty_trust(self):
        a,b,c,d=scenario()
        d["transport"]="tcp";d["trust_domain"]=""
        for s in c:s["trust_domain"]=""
        r=plan_group(a,[],c,d)
        self.assertTrue(r["feasible_local_topology"])
        self.assertTrue(all(p["nic_port"] is None for p in r["placements"]))
        self.assertFalse(r["peer_connectivity_verified"])


if __name__=="__main__":unittest.main()
