import unittest
from nexus.terraform_lab import RESOURCES,CHECKS,TF_VERSION,PROVIDER,plan_actions,drift_summary,validate_report


class TerraformLabTests(unittest.TestCase):
    def plan(self,action):
        return {"resource_changes":[{"address":x,"mode":"managed","change":{"actions":[action]}}
                                    for x in sorted(RESOURCES)]}

    def report(self):
        return {"schema_version":1,"mode":"synthetic_terraform_lifecycle","status":"passed",
                "terraform_version":TF_VERSION,"docker_provider_version":PROVIDER,
                "create_actions":dict.fromkeys(sorted(RESOURCES),"create"),
                "destroy_actions":dict.fromkeys(sorted(RESOURCES),"delete"),
                "state_after_apply":sorted(RESOURCES),"state_after_destroy":[],
                "second_plan_exit_code":0,"postgres_observed":["1|alpha","2|beta"],
                "kafka_observed":["alpha","beta","gamma"],"published_ports":0,
                "containers_removed":2,"networks_removed":1,"validation":dict.fromkeys(sorted(CHECKS),True)}

    def test_plan_exact(self):
        self.assertEqual(plan_actions(self.plan("create")),dict.fromkeys(RESOURCES,"create"))
        self.assertEqual(plan_actions(self.plan("delete")),dict.fromkeys(RESOURCES,"delete"))

    def test_unexpected_address(self):
        p=self.plan("create")
        p["resource_changes"][0]["address"]="docker_container.other"
        with self.assertRaises(ValueError):
            plan_actions(p)

    def test_replacement_rejected(self):
        p=self.plan("create")
        p["resource_changes"][0]["change"]["actions"]=["delete","create"]
        with self.assertRaises(ValueError):
            plan_actions(p)

    def test_drift_summary_never_exposes_values(self):
        plan={"resource_changes":[{"address":"docker_container.postgres","change":{
            "actions":["update"],"before":{"memory_swap":1536,"env":["SECRET=before"]},
            "after":{"memory_swap":768,"env":["SECRET=after"]}}}]}
        result=drift_summary(plan)
        self.assertEqual(result,[{"resource":"docker_container.postgres","actions":["update"],
                                  "attributes":["env","memory_swap"]}])
        self.assertNotIn("SECRET",str(result))
        self.assertEqual(drift_summary(self.plan("no-op")),[])

    def test_valid_report(self):
        self.assertTrue(validate_report(self.report()))

    def test_nonconverged_or_leaked_resources(self):
        for k,v in (("second_plan_exit_code",2),("state_after_destroy",["docker_network.lab"]),
                    ("published_ports",1),("containers_removed",1),("kafka_observed",["alpha"])):
            r=self.report()
            r[k]=v
            with self.subTest(k=k),self.assertRaises(ValueError):
                validate_report(r)
