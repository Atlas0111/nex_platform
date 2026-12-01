"""Fail-closed local admission policy for the bounded control plane.

Caller role labels are fixture inputs, not authenticated identities. This is an
application policy gate, not an OS sandbox or an IAM system.
"""
import json
from pathlib import Path

from nexus.control_plan import DEFAULT,TASKS,validate,digest
from nexus.reliability import require

ROOT=Path(__file__).resolve().parents[2]
POLICY=ROOT/"contracts/control_policy.json"
ROLES={"viewer":{"actions":["inspect"],"targets":[]},
       "operator":{"actions":["inspect","execute"],"targets":["verify_publication","verify_evidence"]},
       "reviewer":{"actions":["inspect","review"],"targets":[]}}
LIMITS={"max_cpu":2,"max_memory_mib":512,"max_parallel":2,"max_attempt_seconds":70}
ACTIONS={"inspect","execute","review"}

def load_policy(path=POLICY):
    p=json.loads(Path(path).read_text())
    require(set(p)=={"schema_version","scope","roles","execution","publication"} and p["schema_version"]==1,
            "policy schema")
    require(p["roles"]==ROLES and p["execution"]==LIMITS,"unreviewed policy change")
    require(isinstance(p["scope"],str) and isinstance(p["publication"],str),"policy documentation")
    return p

def decision(role,action,plan,policy=None):
    p=load_policy() if policy is None else policy
    require(p.get("schema_version")==1 and p.get("roles")==ROLES and p.get("execution")==LIMITS,"policy drift")
    plan_id=None
    try:
        validate(plan)
        plan_id=plan["plan_id"]
    except (ValueError,KeyError,TypeError):
        pass
    # Redact unknown caller-supplied strings instead of exporting arbitrary input.
    safe_role=role if isinstance(role,str) and role in ROLES else "unknown"
    safe_action=action if isinstance(action,str) and action in ACTIONS else "unknown"
    reason="allowed"
    if safe_role=="unknown":
        reason="unknown_role"
    elif safe_action=="unknown" or safe_action not in ROLES[safe_role]["actions"]:
        reason="action_denied"
    elif plan_id is None:
        reason="invalid_plan"
    elif safe_action=="execute":
        if not set(plan["targets"])<=set(ROLES[safe_role]["targets"]):
            reason="target_denied"
        elif any(plan["budget"][k]>LIMITS[k if k=="max_parallel" else "max_"+k] for k in DEFAULT):
            reason="budget_denied"
    return {"schema_version":1,"role":safe_role,"action":safe_action,"plan_id":plan_id,
            "policy_sha256":digest(p),"allowed":reason=="allowed","reason":reason}

def admit(role,action,plan,policy=None):
    d=decision(role,action,plan,policy)
    require(d["allowed"],"admission denied: "+d["reason"])
    return d
