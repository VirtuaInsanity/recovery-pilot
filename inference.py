"""Finite hypothesis model. Priors/likelihoods are assumptions, NOT fitted metrics."""

from math import log2

from lab import TUE

# P(signal=yes | cause). A late batch can explain an apparent gap.
PRIOR = {"stale_report": 0.48, "incomplete_load": 0.32, "late_source": 0.14, "unknown": 0.06}
SIGNALS = {
    "publication": dict(zip(PRIOR, (0.98, 0.04, 0.08, 0.40), strict=True)),
    "ledger": dict(zip(PRIOR, (0.03, 0.96, 0.73, 0.50), strict=True)),
    "manifest": dict(zip(PRIOR, (0.02, 0.03, 0.98, 0.55), strict=True)),
}
COST = {"publication": 1, "ledger": 1.2, "manifest": 1.4}
NAMES = {
    "stale_report": "отстал отчёт",
    "incomplete_load": "пропуск загрузки",
    "late_source": "задержка источника",
    "unknown": "другая причина",
}


def signal(tool, result):
    if tool == "publication":
        output = next((row[1:] for row in result["published"] if row[0] == TUE), None)
        return output != result["loaded"]
    if tool == "ledger":
        return bool(result["missing"] or result["extra"])
    return not result["runs"] or not result["runs"][0][2] or not result["expected"][0]


def posterior(observations):
    weights = PRIOR.copy()
    for tool, observation in observations.items():
        yes = signal(tool, observation)
        for cause, likelihood in SIGNALS[tool].items():
            weights[cause] *= likelihood if yes else 1 - likelihood
    norm = sum(weights.values())
    return {key: weight / norm for key, weight in weights.items()}


def entropy(p):
    return -p * log2(p) - (1 - p) * log2(1 - p)


def gain_per_cost(weights, tool):
    # Mutual information of the next binary observation and the hidden cause.
    likelihoods = SIGNALS[tool]
    expected = sum(weights[key] * p for key, p in likelihoods.items())
    conditional = sum(weights[key] * entropy(p) for key, p in likelihoods.items())
    return (entropy(expected) - conditional) / COST[tool]


def diagnose(context):
    observed = context["observations"]
    weights = posterior(observed)
    cause, runner_up = sorted(weights, key=weights.get, reverse=True)[:2]
    if "manifest" in observed and not observed["manifest"]["expected"][0]:
        cause, runner_up = "unknown", cause
    reason = f"Вероятнее: {NAMES[cause]}. Альтернатива: {NAMES[runner_up]}."
    prior = context["previous"]
    if prior and cause != prior["cause"]:
        reason = f"Пересмотр: {NAMES[prior['cause']]} → {NAMES[cause]}."
    if "publication" in observed:
        result = observed["publication"]
        output = [row[1:] for row in result["published"] if row[0] == TUE]
        reason += f" Факты (шт., коп.): {result['loaded']}, отчёт: {output}."
    if "ledger" in observed:
        ledger = observed["ledger"]
        if ledger["missing"]:
            day, sale, amount = ledger["missing"][0]
            reason += f" Нет {sale} за {day} на {amount} коп."
        elif not ledger["extra"]:
            reason += " Ключи совпадают."
    if "manifest" in observed and signal("manifest", observed["manifest"]):
        reason += " Источник не подтверждён."
    if context["remaining"]:
        probe = max(context["remaining"], key=lambda tool: gain_per_cost(weights, tool))
        return cause, reason, probe, "none"

    # A failed forecast gets no second chance. Rank surviving proofs by scope.
    candidates = {"stale_report": ("publish", "day"), "incomplete_load": ("day", "publish")}.get(
        cause, ()
    )
    for plan in candidates:
        trials = context["trials"].get(plan)
        if (
            trials
            and plan not in context["rejected"]
            and all(not trial["errors"] for trial in trials.values())
        ):
            return cause, reason, "none", plan
    return cause, reason, "none", "none"
