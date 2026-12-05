# kube-scheduler-evaluator Reference Implementation

kube-scheduler-evaluator-reference enables you to run reference scenarios locally using [kube-scheduler-evaluator](https://github.com/pfnet/kube-scheduler-evaluator) and docker-compose.

## Quick Start

```bash
git clone https://github.com/pfnet/kube-scheduler-evaluator-reference.git
cd kube-scheduler-evaluator-reference

make  # Up and run evaluation
make open  # Grafana dashboard; url: http://localhost:3000, user: admin, password: password

make clean # Stop and clean up
```

## Scenarios

Each experiment has its own directory under `experiments/` with its entry point. Choose the schedulers with `--schedulers` (comma-separated names, run in the order written; `default`, `fgd`, `tetris`), where records go with `--out`, and, when you want metrics, where to send them with `--metrics-url`.

- `experiments/example`: A simple scenario that includes an explanation of how to create your own scenario.
- `experiments/gpu2023`: A scenario for replaying trace data from [alibaba/clusterdata](https://github.com/alibaba/clusterdata). `--nodes` and `--pods` take a file path or a URL.
- `experiments/fgd-tetris`: Runs FGD and Tetris on a shrunk openb input version.
- `experiments/smoke`: Small scenarios for checking the evaluator's features by hand. `--scenario` chooses `service` (a service the scenario deletes after 100 seconds), `unfinished-service` (a service that is still running when the run ends), `job` (two tasks of one job), `devices` (Pods that each ask for one GPU and one FPGA, written in a way different from the Alibaba adapter's; run it with `--schedulers=tetris`) or `constraint` (a node in zone a, a node in zone b and a Pod whose nodeSelector asks for zone a; run it with `--schedulers=zone-aware,zone-blind`: `zone-aware` places the Pod on the zone a node, and `zone-blind` places it on the zone b node whatever its nodeSelector says, which the evaluator refuses). These two schedulers are offered by `experiments/smoke` only.

## `externalMode`

Every experiment's entry point takes `--external` to run against a real cluster's kube-scheduler (external execution mode) instead of one inside the evaluator. `make ext` starts the kwok cluster and runs `experiments/example` with `--external`.

Only schedulers that are kube-scheduler without added plugins can run this way (`default`). `fgd`, `tetris` and the schedulers `experiments/smoke` adds are refused, with their names, before anything runs.

```bash
make ext  # Up and run evaluation in externalMode
make open
make clean
```

## 謝辞

この成果は、国立研究開発法人新エネルギー・産業技術総合開発機構（ＮＥＤＯ）の
「ポスト５Ｇ情報通信システム基盤強化研究開発事業」（JPNP20017）の委託事業の結果得られたものです。
