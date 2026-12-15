"""One durable job per investigation. Each tick commits exactly one transition."""

import json
import secrets
import time
from dataclasses import dataclass

from analyst import TOOLS, Analyst, inspect
from lab import TUE, WED, digest, pack, restore_day
from shadow import (
    admissible,
    compare,
    partition,
    passes,
    permitted,
    problems,
    prove,
    repair,
    total,
)


@dataclass
class Case:
    id: int
    stage: str
    due: int
    snapshot: str
    state: dict
    version: int


def latest(db):
    rows = db.rows("SELECT * FROM cases ORDER BY id DESC LIMIT 1")
    if rows:
        cid, stage, due, fingerprint, state, version = rows[0]
        return Case(cid, stage, due, fingerprint, json.loads(state), version)


def save(db, case, stage, event, payload=None, due=0):
    result = db.sql(
        """UPDATE cases SET stage=?,due=?,snapshot=?,state=?,version=version+1
                       WHERE id=? AND version=?""",
        (stage, due, case.snapshot, pack(case.state), case.id, case.version),
    )
    if result.rowcount != 1:
        raise RuntimeError("Case changed concurrently")
    db.sql(
        "INSERT INTO history VALUES (?,?,?,?)", (case.id, case.version + 1, event, pack(payload))
    )
    return event


def notify(db, case, kind, body):
    # Refresh one local inbox card on replanning; history retains every old version.
    db.sql(
        """INSERT INTO notices VALUES (?,?,?,?)
              ON CONFLICT(episode,kind) DO UPDATE
              SET case_id=excluded.case_id, body=excluded.body""",
        (case.state["episode"], kind, case.id, body),
    )


def escalate(db, case, reason, details=None):
    notify(db, case, "escalation", f"#{case.id}: {reason} Автозапись остановлена.")
    return save(db, case, "escalated", "escalated", {"reason": reason, "details": details})


def target(image):
    """A new sale on Wednesday must not undo a Tuesday refusal or failed verification."""
    return digest([partition(image, table, TUE) for table in ("runs", "source", "facts", "report")])


def detect(db, case, snapshot, analyst):
    errors = problems(snapshot)
    continuation = case and case.stage in ("superseded", "escalated")
    if not errors:
        if continuation:
            case.snapshot = digest(snapshot)
            return save(db, case, "resolved", "recovered_externally", snapshot["report"])
        return "idle"
    cid = case.id + 1 if case else 1
    state = {
        "analyst": [analyst.model, analyst.port],
        "observations": {},
        "rejected": [],
        "initial_errors": errors,
        "episode": case.state["episode"] if continuation else cid,
        "previous": case.state.get("last") if continuation else None,
    }
    row = Case(cid, "investigate", 0, digest(snapshot), state, 0)
    db.sql("INSERT INTO cases VALUES (?,'investigate',0,?,'{}',0)", (cid, row.snapshot))
    return save(
        db,
        row,
        "investigate",
        "detected",
        {"dag": snapshot["runs"], "errors": errors, "snapshot": row.snapshot},
    )


def supersede(db, case, snapshot):
    case.state.pop("approval", None)
    case.state.pop("request", None)
    return save(
        db,
        case,
        "superseded",
        "snapshot_changed",
        {"old": case.snapshot, "new": digest(snapshot), "write": False},
    )


def context_for(case, snapshot):
    state = case.state
    observed = state["observations"]
    return {
        "dag_runs": snapshot["runs"],
        "report": snapshot["report"],
        "previous": state.get("last") or state["previous"],
        "observations": observed,
        "remaining": [tool for tool in TOOLS if tool not in observed],
        "rejected": state["rejected"],
        "trials": state.get("trials", {}),
    }


def money(cents):
    return f"{cents // 100}.{cents % 100:02d}"


def ask_owner(db, case, snapshot):
    old = partition(snapshot, "report", TUE)
    before = money(old[0][2]) if old else "нет отчёта"
    after = money(total(partition(snapshot, "source", TUE))[1])
    wed = money(partition(snapshot, "report", WED)[0][2])
    ticket = secrets.token_hex(8)
    case.state["request"] = ticket
    scope = "отчёт" if case.state["plan"] == "publish" else "факты и отчёт"
    question = (
        f"#{case.id}: вторник {TUE} закрыт. Пересчитать только {scope} за вторник "
        f"({before} → {after} ₽)? Среда остаётся {wed} ₽. "
        f"Отказ сохранит расхождение. approve {case.id} {ticket} / deny {case.id} {ticket}"
    )
    notify(db, case, "decision", question)
    return save(db, case, "needs_owner", "decision_requested", question)


def decide(db, cid, token, approved):
    with db.transaction():
        case = latest(db)
        if not (
            case
            and token.isascii()
            and case.id == cid
            and case.stage == "needs_owner"
            and secrets.compare_digest(case.state["request"], token)
        ):
            raise ValueError("No matching pending decision")
        image = db.snapshot()
        if digest(image) != case.snapshot:
            return supersede(db, case, image)
        case.state.pop("request")
        if not approved:
            case.state["blocked"] = target(image)
            return save(db, case, "denied", "denied")
        case.state["approval"] = digest([cid, case.snapshot, case.state["plan"]])
        return save(db, case, "ready", "approved", case.state["plan"])


def consider(db, case, image, proposal, now):
    state = case.state
    state["last"] = proposal
    if proposal["provider"] == "failed":
        return escalate(db, case, proposal["reason"])
    tool = proposal["probe"]
    if tool != "none":
        evidence = inspect(image, tool)
        state["observations"][tool] = evidence
        return save(db, case, "investigate", "probe", {"proposal": proposal, "data": evidence})
    if len(state["observations"]) != len(TOOLS):
        return escalate(db, case, "Недостаточно проверок.")
    if not admissible(image):
        if (
            image["runs"]
            and image["runs"][0][:3] == [TUE, "success", 0]
            and partition(image, "source", TUE)
        ):
            return save(db, case, "wait_source", "waiting_for_seal", proposal, now + 5)
        return escalate(db, case, "Нужна сверка источника и строк за обе даты.", problems(image))
    plan = proposal["plan"]
    if proposal["cause"] == "unknown" or plan == "none":
        return escalate(db, case, "Нет уверенной гипотезы.", proposal)
    if not permitted(image, plan) or not passes(state["trials"], plan):
        state["rejected"].append(plan)
        if len(state["rejected"]) >= 2:
            return escalate(db, case, "Предложенные планы не прошли проверку.", proposal)
        return save(db, case, "investigate", "plan_rejected", proposal)
    state["plan"] = plan
    if image["runs"][0][3]:
        return ask_owner(db, case, image)
    return save(db, case, "ready", "plan_verified", proposal)


def execute(db, case, image, now):
    state = case.state
    plan = state["plan"]
    if digest(image) != case.snapshot:
        return supersede(db, case, image)
    if not prove(image, plan):
        return escalate(db, case, "Повторная проверка плана не прошла.")
    approval = digest([case.id, case.snapshot, plan])
    if image["runs"][0][3] and state.get("approval") != approval:
        return escalate(db, case, "Нет решения для этой версии закрытого отчёта.")
    # The write, undo image, unique effect key and future verification commit together.
    repair(db, plan, image)
    db.bump()
    after = db.snapshot()
    case.snapshot = digest(after)
    db.sql("INSERT INTO actions VALUES (?,?,?,?,0)", (case.id, plan, pack(image), case.snapshot))
    return save(db, case, "verify", "committed", after["report"], now + 1)


def verify(db, case, image):
    errors = problems(image)
    original = json.loads(
        db.rows("SELECT before_image FROM actions WHERE case_id=?", (case.id,))[0][0]
    )
    if partition(image, "source", TUE) != partition(original, "source", TUE):
        errors.append("Контрольные строки вторника изменились")
    if image["runs"] != original["runs"]:
        errors.append("Изменился манифест")
    if not set(map(tuple, partition(original, "source", WED))).issubset(
        set(map(tuple, partition(image, "source", WED)))
    ):
        errors.append("Утеряны или изменены строки среды")
    case.snapshot = digest(image)
    if errors:
        case.state["blocked"] = target(image)
        return escalate(db, case, f"Сверка после исправления не прошла: {errors[0]}", errors)
    return save(db, case, "resolved", "verified", image["report"])


def undo(db, cid):
    with db.transaction():
        case = latest(db)
        rows = db.rows(
            "SELECT before_image,post_hash FROM actions WHERE case_id=? AND undone=0", (cid,)
        )
        if not (rows and case and case.id == cid and digest(db.snapshot()) == rows[0][1]):
            raise ValueError("Rollback refused: no current matching action")
        restore_day(db, json.loads(rows[0][0]))
        db.bump()
        case.snapshot = digest(db.snapshot())
        case.state["blocked"] = target(db.snapshot())
        db.sql("UPDATE actions SET undone=1 WHERE case_id=?", (cid,))
        return save(db, case, "rolled_back", "rolled_back", db.snapshot()["report"])


def tick(db, analyst=None, now=None):
    """Never hold the transaction open for an external inference call."""
    now = int(time.time()) if now is None else now
    analyst = analyst or Analyst()
    with db.transaction():
        case = latest(db)
        image = db.snapshot()
        if not case or case.stage == "superseded":
            return detect(db, case, image, analyst)
        changed = digest(image) != case.snapshot
        if case.stage == "verify":
            return "idle" if now < case.due else verify(db, case, image)
        if case.stage in ("resolved", "escalated", "denied", "rolled_back"):
            if case.state.get("blocked") == target(image):
                return "idle"
            return detect(db, case, image, analyst) if changed else "idle"
        if changed:
            return supersede(db, case, image)
        if now < case.due or case.stage == "needs_owner":
            return "idle"
        if case.stage == "wait_source":
            return escalate(db, case, "Источник не подтвердил полноту за отведённое время.")
        if case.stage == "ready":
            return execute(db, case, image, now)
        if case.stage != "investigate":
            return escalate(db, case, "Неизвестное состояние.")
        state = case.state
        if state["analyst"] != [analyst.model, analyst.port]:
            raise ValueError("Resume investigation with its original model and port")
        if len(state["observations"]) == len(TOOLS) and "trials" not in state and admissible(image):
            state["trials"] = compare(image)
            return save(db, case, "investigate", "shadow", state["trials"])
        context = context_for(case, image)

    proposal = analyst.infer(context)
    with db.transaction():
        current = latest(db)
        if (case.id, case.version) != (current.id, current.version):
            return "retry"
        fresh = db.snapshot()
        if digest(fresh) != case.snapshot:
            return supersede(db, case, fresh)
        return consider(db, case, fresh, proposal, now)


def run(db, analyst=None, now=None):
    """Drain ready jobs only. Sleep policy belongs to the caller, not the database."""
    for _ in range(64):
        event = tick(db, analyst, now)
        if event == "idle":
            return
        yield event
    raise RuntimeError("Unexpected number of state transitions")
