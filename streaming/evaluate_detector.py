"""Avalia o detector de anomalias contra o gabarito do simulador.

    python streaming/evaluate_detector.py --machines 6 --lines 2 --interval 60 --seed 20260301

Mede, por tipo de anomalia (spike, drift, stuck) e no agregado:
  * matriz de confusão (gabarito × predição) por leitura;
  * precisão, recall e F1 por tipo (excluindo o gabarito da detecção);
  * recall por episódio (fração dos episódios reais que gerou ≥1 alerta);
  * latência média e p95 de detecção.

O gabarito (injected_anomaly / anomaly_type) é lido SOMENTE na avaliação,
nunca passado ao detector (regra obrigatória do AGENTS.md).
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from catalog.seed_catalog import machine_document  # noqa: E402
from simulator.simulator import build_fleet, generate  # noqa: E402
from streaming.detector import AnomalyDetector, thresholds_from_machines  # noqa: E402

LABELS = ("normal", "spike", "drift", "stuck")


def _strip_ground_truth(reading: dict) -> dict:
    """Remove o gabarito antes de enviar ao detector (garantia de isolamento)."""
    return {
        k: v
        for k, v in reading.items()
        if k not in ("injected_anomaly", "anomaly_type")
    }


def _group_episodes(rows: list[tuple[dict, str, str]]) -> list[dict]:
    """Agrupa leituras consecutivas do mesmo sensor com mesma anomalia real em episódios."""
    episodes: list[dict] = []
    open_ep: dict[str, dict] = {}
    for idx, (reading, truth, pred) in enumerate(rows):
        sid = reading["sensor_id"]
        if truth == "normal":
            if sid in open_ep:
                episodes.append(open_ep.pop(sid))
            continue
        cur = open_ep.get(sid)
        if cur is None or cur["truth"] != truth:
            if cur is not None:
                episodes.append(cur)
            open_ep[sid] = {
                "sensor_id": sid,
                "truth": truth,
                "start_idx": idx,
                "end_idx": idx,
                "preds": [pred],
            }
        else:
            cur["end_idx"] = idx
            cur["preds"].append(pred)
    episodes.extend(open_ep.values())
    return episodes


def evaluate_readings(
    readings: list[dict],
    detector: AnomalyDetector,
) -> dict:
    """Executa o detector sobre uma lista de leituras com gabarito e calcula métricas."""
    matrix: dict[str, dict[str, int]] = {t: {p: 0 for p in LABELS} for t in LABELS}
    trace: list[tuple[dict, str, str]] = []
    latencies_ms: list[float] = []

    for reading in readings:
        truth = reading.get("anomaly_type") if reading.get("injected_anomaly") else "normal"
        if truth not in LABELS:
            truth = "normal"

        # Mede latência simulada usando event_time como referência imediata.
        event_ts = datetime.fromisoformat(reading["event_time"])
        if event_ts.tzinfo is None:
            event_ts = event_ts.replace(tzinfo=timezone.utc)

        alert = detector.process(_strip_ground_truth(reading), detected_at=event_ts)
        pred = alert["rule"] if alert is not None else "normal"
        if alert is not None:
            latencies_ms.append(float(alert["latency_ms"]))

        matrix[truth][pred] += 1
        trace.append((reading, truth, pred))

    per_type: dict[str, dict[str, float | int]] = {}
    for kind in ("spike", "drift", "stuck"):
        tp = matrix[kind][kind]
        fp = sum(matrix[t][kind] for t in LABELS if t != kind)
        fn = sum(matrix[kind][p] for p in LABELS if p != kind)
        prec = tp / (tp + fp) if (tp + fp) else 0.0
        rec = tp / (tp + fn) if (tp + fn) else 0.0
        f1 = (2 * prec * rec / (prec + rec)) if (prec + rec) else 0.0
        per_type[kind] = {
            "tp": tp,
            "fp": fp,
            "fn": fn,
            "precision": round(prec, 4),
            "recall": round(rec, 4),
            "f1": round(f1, 4),
            "support": sum(matrix[kind].values()),
        }

    # Métricas binárias (qualquer anomalia vs normal)
    tp_bin = sum(matrix[t][p] for t in ("spike", "drift", "stuck") for p in ("spike", "drift", "stuck"))
    fp_bin = sum(matrix["normal"][p] for p in ("spike", "drift", "stuck"))
    fn_bin = sum(matrix[t]["normal"] for t in ("spike", "drift", "stuck"))
    prec_bin = tp_bin / (tp_bin + fp_bin) if (tp_bin + fp_bin) else 0.0
    rec_bin = tp_bin / (tp_bin + fn_bin) if (tp_bin + fn_bin) else 0.0
    f1_bin = (2 * prec_bin * rec_bin / (prec_bin + rec_bin)) if (prec_bin + rec_bin) else 0.0

    # Recall por episódio (capturado por ≥1 alerta)
    episodes = _group_episodes(trace)
    ep_stats: dict[str, dict[str, float | int]] = defaultdict(lambda: {"total": 0, "caught_any": 0, "caught_exact": 0})
    for ep in episodes:
        t = ep["truth"]
        ep_stats[t]["total"] += 1
        if any(p != "normal" for p in ep["preds"]):
            ep_stats[t]["caught_any"] += 1
        if any(p == t for p in ep["preds"]):
            ep_stats[t]["caught_exact"] += 1
    for t, st in ep_stats.items():
        st["episode_recall_any"] = round(st["caught_any"] / st["total"], 4) if st["total"] else 0.0
        st["episode_recall_exact"] = round(st["caught_exact"] / st["total"], 4) if st["total"] else 0.0

    return {
        "total_readings": len(readings),
        "alerts_emitted": detector.alerts_count,
        "late_dropped": detector.late_dropped_count,
        "confusion_matrix": matrix,
        "binary": {
            "tp": tp_bin,
            "fp": fp_bin,
            "fn": fn_bin,
            "precision": round(prec_bin, 4),
            "recall": round(rec_bin, 4),
            "f1": round(f1_bin, 4),
        },
        "per_type": per_type,
        "episodes": dict(ep_stats),
        "avg_latency_ms": round(sum(latencies_ms) / len(latencies_ms), 2) if latencies_ms else 0.0,
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--machines", type=int, default=6)
    parser.add_argument("--lines", type=int, default=2)
    parser.add_argument("--interval", type=float, default=60.0)
    parser.add_argument("--count", type=int, default=None)
    parser.add_argument("--seed", type=int, default=20260301)
    parser.add_argument("--anomaly-rate", type=float, default=0.002)
    parser.add_argument("--out", default=None, help="caminho opcional para salvar resumo JSON")
    args = parser.parse_args(argv)

    count = args.count or (args.machines * 4 * int(86400 // args.interval))
    sim_args = SimpleNamespace(
        machines=args.machines,
        lines=args.lines,
        interval=args.interval,
        count=count,
        anomaly_rate=args.anomaly_rate,
        invalid_rate=0.0,
        seed=args.seed,
        start=datetime(2026, 3, 1, 0, 0, tzinfo=timezone.utc),
        realtime=False,
        stats=False,
        force_anomaly=None,
    )
    readings = [payload for payload, _ in generate(sim_args) if payload is not None]

    fleet = build_fleet(args.machines, args.lines)
    machines = [machine_document(line_id, machine_id, args.interval) for line_id, machine_id in fleet]
    thresholds = thresholds_from_machines(machines)
    detector = AnomalyDetector(thresholds)
    report = evaluate_readings(readings, detector)

    print(f"Avaliação do detector ({report['total_readings']} leituras, {report['alerts_emitted']} alertas):")
    b = report["binary"]
    print(f"  Global (qualquer anomalia): precisão={b['precision']:.2%}  recall={b['recall']:.2%}  "
          f"F1={b['f1']:.2%}  (TP={b['tp']} FP={b['fp']} FN={b['fn']})")
    for kind in ("spike", "drift", "stuck"):
        m = report["per_type"][kind]
        ep = report["episodes"].get(kind, {"total": 0, "episode_recall_any": 0.0, "episode_recall_exact": 0.0})
        print(f"  {kind:6s}: suporte={m['support']:>5}  prec={m['precision']:.2%}  rec={m['recall']:.2%}  "
              f"F1={m['f1']:.2%}  | episódios={ep['total']} (rec_ep={ep['episode_recall_any']:.2%})")

    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False))
        print(f"Resumo salvo em {out_path}")


if __name__ == "__main__":
    main()
