"""Deterministic, bounded execution planning for an allowlisted local task DAG."""
import argparse
import hashlib
import json
from pathlib import Path

from nexus.ingestion import atomic_json
from nexus.reliability import require

# Planning units, not measured resource use or cloud billing.
TASKS={
    "validate_inputs":{"dependencies":[],"cpu":1,"memory_mib":128,"seconds":5,"attempts":2},
    "publish_fixture":{"dependencies":["validate_inputs"],"cpu":1,"memory_mib":256,"seconds":15,"attempts":2},
    "verify_publication":{"dependencies":["publish_fixture"],"cpu":1,"memory_mib":128,"seconds":5,"attempts":2},
    "verify_evidence":{"dependencies":["validate_inputs"],"cpu":1,"memory_mib":128,"seconds":10,"attempts":2},
}
DEFAULT={"cpu":2,"memory_mib":512,"max_parallel":2,"attempt_seconds":70}

def digest(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(",",":"),allow_nan=False).encode()).hexdigest()

def build(targets,budget=None):
    budget=dict(DEFAULT if budget is None else budget)
    require(set(budget)==set(DEFAULT) and all(type(v) is int and 0<v<=DEFAULT[k] for k,v in budget.items()),"bounded budget")
    require(isinstance(targets,list) and 1<=len(targets)<=len(TASKS) and all(isinstance(t,str) and t in TASKS for t in targets) and len(set(targets))==len(targets),"allowlisted unique targets")
    selected=set()
    visiting=set()
    def visit(task):
        require(task not in visiting,"dependency cycle")
        if task in selected:
            return
        visiting.add(task)
        for dep in TASKS[task]["dependencies"]:
            visit(dep)
        visiting.remove(task)
        selected.add(task)
    for target in targets:
        visit(target)
    tasks={k:{**TASKS[k],"dependencies":list(TASKS[k]["dependencies"])} for k in sorted(selected)}
    total=sum(t["seconds"]*t["attempts"] for t in tasks.values())
    require(total<=budget["attempt_seconds"],"attempt-seconds budget exceeded")
    done=set()
    waves=[]
    while done!=selected:
        ready=sorted(k for k in selected-done if set(tasks[k]["dependencies"])<=done)
        wave=[]
        cpu=memory=0
        for k in ready:
            t=tasks[k]
            if len(wave)<budget["max_parallel"] and cpu+t["cpu"]<=budget["cpu"] and memory+t["memory_mib"]<=budget["memory_mib"]:
                wave.append(k)
                cpu+=t["cpu"]
                memory+=t["memory_mib"]
        require(bool(wave),"task cannot fit budget or dependency deadlock")
        waves.append({"tasks":wave,"cpu":cpu,"memory_mib":memory})
        done.update(wave)
    result={"schema_version":1,"targets":sorted(targets),"budget":budget,"tasks":tasks,
            "waves":waves,"reserved_attempt_seconds":total}
    return {**result,"plan_id":digest(result)}

def validate(plan):
    require(isinstance(plan,dict) and plan==build(plan["targets"],plan["budget"]),"plan drift")
    return True

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--targets",nargs="+",required=True)
    p.add_argument("--output",type=Path,required=True)
    p.add_argument("--cpu",type=int,default=DEFAULT["cpu"])
    p.add_argument("--memory-mib",type=int,default=DEFAULT["memory_mib"])
    p.add_argument("--max-parallel",type=int,default=DEFAULT["max_parallel"])
    p.add_argument("--attempt-seconds",type=int,default=DEFAULT["attempt_seconds"])
    a=p.parse_args()
    require(not a.output.exists(),"fresh output required")
    plan=build(a.targets,{"cpu":a.cpu,"memory_mib":a.memory_mib,"max_parallel":a.max_parallel,"attempt_seconds":a.attempt_seconds})
    atomic_json(a.output,plan)
    print(json.dumps(plan,sort_keys=True))

if __name__=="__main__":
    main()
