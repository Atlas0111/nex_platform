import copy
import unittest
from nexus.container_lab import CHECKS,SCOPE,validate_report

class ContainerLabTests(unittest.TestCase):
    def setUp(self):
        config={"user":"10001:10001","read_only":True,"network_mode":"none","published_ports":False,
                "memory_bytes":536870912,"nano_cpus":1000000000,"pids_limit":64,
                "cap_drop_all":True,"no_new_privileges":True}
        first={"container_id":"a"*64,"image_id":"sha256:"+"b"*64,"configuration":config,
               "uid":10001,"health":"healthy","snapshot_sha256":"c"*64,"capability_count":23,
               "status_counts":{"200":5,"405":1}}
        replacement=copy.deepcopy(first)
        replacement.update(container_id="d"*64,status_counts={"200":4})
        self.report={"schema_version":1,"mode":"synthetic_api_container","status":"passed","scope":SCOPE,
                     "snapshot_sha256":"c"*64,"capability_count":23,"observed":{"first":first,"replacement":replacement},
                     "previous_container_removed":True,"validation":dict.fromkeys(CHECKS,True)}

    def test_expected_restart(self):
        self.assertTrue(validate_report(self.report))

    def test_public_port_fails(self):
        self.report["observed"]["first"]["configuration"]["published_ports"]=True
        with self.assertRaises(ValueError):
            validate_report(self.report)

    def test_counter_did_not_reset(self):
        self.report["observed"]["replacement"]["status_counts"]["405"]=1
        with self.assertRaises(ValueError):
            validate_report(self.report)

    def test_same_container_fails(self):
        self.report["observed"]["replacement"]["container_id"]="a"*64
        with self.assertRaises(ValueError):
            validate_report(self.report)
