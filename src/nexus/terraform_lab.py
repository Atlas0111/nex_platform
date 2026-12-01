"""Disposable local Docker IaC lifecycle with observed plans and service probes."""
import argparse
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile
import time
from uuid import uuid4

from nexus.ingestion import atomic_json,utc_now
from nexus.reliability import require

ROOT=Path(__file__).resolve().parents[2]
TF_VERSION="1.11.4"
PROVIDER="3.6.2"
RESOURCES={"docker_network.lab","docker_image.postgres","docker_image.kafka",
           "docker_container.postgres","docker_container.kafka"}
CHECKS={"pinned_runtime","validated_configuration","exact_create_plan","applied_resources",
        "no_published_ports","postgres_sql","kafka_roundtrip","second_plan_no_changes",
        "exact_destroy_plan","empty_state_after_destroy","isolated_resources_removed"}


def plan_actions(plan):
    entries=plan["resource_changes"]
    require(isinstance(entries,list) and len(entries)==len(RESOURCES),"plan resource coverage")
    actions={}
    for x in entries:
        require(x["address"] in RESOURCES and x["address"] not in actions and x.get("mode")=="managed",
                "unexpected resource address")
        action=x["change"]["actions"]
        require(action in (["create"],["delete"],["no-op"]),"unexpected plan action")
        actions[x["address"]]=action[0]
    require(set(actions)==RESOURCES,"plan resource coverage")
    return actions


def drift_summary(plan):
    """Report only known resource addresses, action names and changed attribute names."""
    result=[]
    for entry in plan.get("resource_changes",[]):
        change=entry.get("change",{})
        actions=change.get("actions",[])
        if actions==["no-op"]:
            continue
        before=change.get("before") or {}
        after=change.get("after") or {}
        fields=sorted(k for k in set(before)|set(after) if before.get(k)!=after.get(k))
        result.append({"resource":entry["address"] if entry.get("address") in RESOURCES else "unexpected",
                       "actions":[a for a in actions if a in ("create","delete","update","read")],
                       "attributes":fields})
    return result


def validate_report(r):
    require(r["schema_version"]==1 and r["mode"]=="synthetic_terraform_lifecycle" and
            r["status"]=="passed" and r["terraform_version"]==TF_VERSION and
            r["docker_provider_version"]==PROVIDER,"Terraform report identity")
    require(r["create_actions"]==dict.fromkeys(sorted(RESOURCES),"create") and
            r["destroy_actions"]==dict.fromkeys(sorted(RESOURCES),"delete"),"Terraform plan accounting")
    require(r["state_after_apply"]==sorted(RESOURCES) and r["state_after_destroy"]==[] and
            r["second_plan_exit_code"]==0,"Terraform convergence")
    require(r["postgres_observed"]==["1|alpha","2|beta"] and
            r["kafka_observed"]==["alpha","beta","gamma"],"service probe parity")
    require(r["published_ports"]==0 and r["containers_removed"]==2 and r["networks_removed"]==1,
            "isolation and cleanup")
    require(set(r["validation"])==CHECKS and all(v is True for v in r["validation"].values()),"Terraform checks")
    return True


class Lab:
    def __init__(self,work):
        self.work=work
        self.prefix="nexus-iac-"+uuid4().hex[:16]
        self.pg=self.prefix+"-pg"
        self.kafka=self.prefix+"-kafka"
        self.password=secrets.token_hex(24)
        self.env={**os.environ,"TF_IN_AUTOMATION":"1","TF_INPUT":"0",
                  "TF_VAR_prefix":self.prefix,"TF_VAR_postgres_password":self.password,
                  "DOCKER_HOST":"unix:///var/run/docker.sock"}
        # Avoid inheriting CLI arguments that might change the planned operations.
        self.env={k:v for k,v in self.env.items() if not k.startswith(("TF_CLI_ARGS","TF_LOG"))}
        self.env.pop("TF_DATA_DIR",None)
        self.env.pop("TF_CLI_CONFIG_FILE",None)
        self.env.pop("TF_WORKSPACE",None)
        self.initialized=False

    def command(self,args,*,allowed=(0,),stdin=None,timeout=120):
        p=subprocess.run(args,cwd=self.work,env=self.env,input=stdin,text=True,
                         stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=timeout)
        if p.returncode not in allowed:
            # Terraform plan/state diagnostics can contain credentials. Never
            # dump whole logs or state. Mask the generated disposable secret.
            message=p.stderr[-1200:].replace(self.password,"[redacted]")
            raise RuntimeError(f"{args[0]} {args[1]} exit {p.returncode}: {message}")
        return p

    def tf(self,*args,**kw):
        return self.command(["terraform",*args],**kw)

    def docker(self,*args,**kw):
        return self.command(["docker",*args],**kw)

    def state(self):
        return sorted(self.tf("state","list").stdout.splitlines())

    def absent(self):
        # Listing success is mandatory; do not equate Docker errors with absence.
        containers=set(self.docker("ps","-a","--format","{{.Names}}").stdout.splitlines())
        networks=set(self.docker("network","ls","--format","{{.Name}}").stdout.splitlines())
        return not ({self.pg,self.kafka}&containers) and self.prefix not in networks

    def wait(self,args):
        deadline=time.monotonic()+90
        while time.monotonic()<deadline:
            try:
                p=self.docker(*args,allowed=(0,1,2,127),timeout=15)
                if p.returncode==0:
                    return
            except subprocess.TimeoutExpired:
                pass
            time.sleep(2)
        raise RuntimeError("service readiness deadline")

    def execute(self):
        require(self.absent(),"isolated names already exist")
        version=json.loads(self.tf("version","-json").stdout)
        require(version["terraform_version"]==TF_VERSION,"Terraform runtime mismatch")
        self.tf("init","-input=false","-no-color",timeout=180)
        self.initialized=True
        version=json.loads(self.tf("version","-json").stdout)
        require(version.get("provider_selections",{}).get("registry.terraform.io/kreuzwerker/docker")==PROVIDER,
                "Docker provider mismatch")
        valid=json.loads(self.tf("validate","-json").stdout)
        require(valid.get("valid") is True,"Terraform configuration invalid")
        self.tf("plan","-input=false","-no-color","-out=create.plan",timeout=180)
        create=plan_actions(json.loads(self.tf("show","-json","create.plan").stdout))
        require(set(create.values())=={"create"},"not a clean create plan")
        self.tf("apply","-input=false","-no-color","create.plan",timeout=240)
        applied=self.state()
        require(applied==sorted(RESOURCES),"applied resource coverage")
        for name in (self.pg,self.kafka):
            ports=json.loads(self.docker("inspect","--format","{{json .HostConfig.PortBindings}}",name).stdout)
            require(not ports,"unexpected published ports")
        self.wait(("exec",self.pg,"pg_isready","-h","127.0.0.1","-U","nexus","-d","nexus"))
        self.wait(("exec",self.kafka,"/opt/kafka/bin/kafka-topics.sh","--bootstrap-server","localhost:9092","--list"))
        self.docker("exec",self.pg,"psql","-v","ON_ERROR_STOP=1","-U","nexus","-d","nexus","-c",
                    "CREATE TABLE probe(id int PRIMARY KEY, label text NOT NULL); INSERT INTO probe VALUES (1,'alpha'),(2,'beta');")
        pg=self.docker("exec",self.pg,"psql","-tA","-v","ON_ERROR_STOP=1","-U","nexus","-d","nexus",
                       "-c","SELECT id,label FROM probe ORDER BY id").stdout.splitlines()
        require(pg==["1|alpha","2|beta"],"PostgreSQL probe mismatch")
        self.docker("exec",self.kafka,"/opt/kafka/bin/kafka-topics.sh","--bootstrap-server","localhost:9092",
                    "--create","--topic","nexus-probe","--partitions","1","--replication-factor","1")
        self.docker("exec","-i",self.kafka,"/opt/kafka/bin/kafka-console-producer.sh","--bootstrap-server",
                    "localhost:9092","--topic","nexus-probe",stdin="alpha\nbeta\ngamma\n",timeout=45)
        kafka=self.docker("exec",self.kafka,"/opt/kafka/bin/kafka-console-consumer.sh","--bootstrap-server",
                         "localhost:9092","--topic","nexus-probe","--from-beginning","--max-messages","3",
                         "--timeout-ms","15000",timeout=45).stdout.splitlines()
        require(kafka==["alpha","beta","gamma"],"Kafka roundtrip mismatch")
        second=self.tf("plan","-input=false","-no-color","-detailed-exitcode","-out=repeat.plan",allowed=(0,2)).returncode
        if second==2:
            drift=drift_summary(json.loads(self.tf("show","-json","repeat.plan").stdout))
            print("Terraform convergence drift (attribute names only): "+json.dumps(drift,sort_keys=True),flush=True)
        require(second==0,"second plan has changes")
        self.tf("plan","-destroy","-input=false","-no-color","-out=destroy.plan")
        destroy=plan_actions(json.loads(self.tf("show","-json","destroy.plan").stdout))
        require(set(destroy.values())=={"delete"},"unexpected destroy plan")
        self.tf("apply","-input=false","-no-color","destroy.plan",timeout=180)
        after=self.state()
        require(after==[] and self.absent(),"destroy left resources")
        return {"terraform_version":version["terraform_version"],"docker_provider_version":PROVIDER,
                "create_actions":create,"destroy_actions":destroy,"state_after_apply":applied,
                "state_after_destroy":after,"second_plan_exit_code":second,"postgres_observed":pg,
                "kafka_observed":kafka,"published_ports":0,"containers_removed":2,"networks_removed":1,
                "validation":dict.fromkeys(sorted(CHECKS),True)}

    def cleanup(self):
        if self.initialized and not self.absent():
            self.tf("destroy","-auto-approve","-input=false","-no-color",timeout=180)
        require(self.absent(),"isolated resources remain after cleanup")


def run(evidence):
    require(not evidence.exists(),"fresh evidence required")
    # Local temp working directory keeps sensitive state, plan and provider
    # files out of the repository, logs, and uploaded evidence.
    with tempfile.TemporaryDirectory(prefix="nexus-terraform-") as tmp:
        work=Path(tmp)
        shutil.copyfile(ROOT/"infra/terraform/main.tf",work/"main.tf")
        lab=Lab(work)
        try:
            result=lab.execute()
        finally:
            lab.cleanup()
    report={"schema_version":1,"mode":"synthetic_terraform_lifecycle","status":"passed",
            "run_id":uuid4().hex,"completed_at":utc_now(),"engine":"Terraform local Docker infrastructure",
            **result,"scope":"Disposable local Docker provider lifecycle: five managed resources, two actual service probes, zero-change repeat plan, verified destroy. Images deliberately retained in local cache. No cloud account, remote state, high availability, production networking or cloud deployment claim."}
    validate_report(report)
    atomic_json(evidence,report)
    print("NEXUS_TERRAFORM_LIFECYCLE_BEGIN")
    print(json.dumps(report,sort_keys=True))
    print("NEXUS_TERRAFORM_LIFECYCLE_END")


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/terraform_lifecycle.json"))
    run(p.parse_args().evidence)


if __name__=="__main__":
    main()
