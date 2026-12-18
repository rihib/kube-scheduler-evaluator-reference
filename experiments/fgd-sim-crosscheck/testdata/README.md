# testdata of the fgd-sim-crosscheck experiment

A small input (5 GPU nodes, 28 pods) and what the original simulator
(hkust-adsl/kubernetes-scheduler-simulator, commit 8f3d6417353c5083c6d56617f255fadd8dc306bc,
its code unchanged) wrote when it ran that input with FGD and with no score plugin
(`original/fgd`, `original/fgd-14-nodes`, `original/name-order`). `original/fgd-random-tie-break` and
`original/random` are what the fork of the simulator wrote (see below). The tests read these files; they
never run the simulator.

## Input

- `source/openb_node_list_gpu_node.csv`, `source/openb_pod_list_small.csv`: the input in the shape of
  the openb trace.
- `openb_pod_list_small/`: the input the way the simulator's own conversion writes it
  (`data/prepare_input.sh` in the simulator). The pod file is the output of
  `python3 data/pod_csv_to_yaml.py source/openb_pod_list_small.csv`; the node file is
  `python3 source/nodeyaml.py source/openb_node_list_gpu_node.csv`, which writes the same shape as
  the simulator's `data/node_yaml/openb_node_list_gpu_node.yaml` (checked by running it on the
  simulator's own `data/csv/openb_node_list_gpu_node.csv`: no difference).

## Original simulator output

Run from the root of the simulator, with `bin/simon` built by `make` (`go build ./cmd`), with the
flags the simulator's `experiments/run_scripts/generate_run_scripts.py` gives FGD (with `-y`):

```
python3 scripts/generate_config_and_run.py -d <dir> -e -b -f <path of openb_pod_list_small> \
  -FGD 1000 -gpusel FGD -dimext share -norm max -tune 1.3 -tuneseed 42 --shuffle-pod=true \
  -y <dir>/snapshot/yaml
```

- `original/fgd/log.txt`: the log the run wrote. `original/fgd/pod-snapshot.yaml`:
  `snapshot/yaml/InitSchedule/pod-snapshot.yaml`.

The same run with no score plugin (the node is chosen by name alone):

```
python3 scripts/generate_config_and_run.py -d <dir> -e -b -f <path of openb_pod_list_small> \
  -gpusel best -tune 1.3 -tuneseed 42 --shuffle-pod=true -y <dir>/snapshot/yaml
```

- `original/name-order/log.txt` and `original/name-order/pod-snapshot.yaml`.

The same input run by the fork of the simulator (`rihib/kubernetes-scheduler-simulator`, commit
0ee71433661d6b95ea605ceff40cfafec79b0308, which can break FGD's ties at random), with the same flags plus the two settings below. Only the log and the
final-state file are kept.

```
# FGD that breaks ties at random
python3 scripts/generate_config_and_run.py -d <dir> -e -b -f <path of openb_pod_list_small> \
  -FGD 1000 -gpusel FGD -dimext share -norm max --tie-break random -tune 1.3 -tuneseed 42 --shuffle-pod=true \
  -y <dir>/snapshot/yaml
# Random, as the simulator's own scripts run it
python3 scripts/generate_config_and_run.py -d <dir> -e -b -f <path of openb_pod_list_small> \
  -Random 1000 -gpusel random -tune 1.3 -tuneseed 42 --shuffle-pod=true -y <dir>/snapshot/yaml
```

- `original/fgd-random-tie-break/` and `original/random/`: `log.txt` (the time stamps of the lines dropped)
  and `pod-snapshot.yaml`. The directory holds only the pod and node files of `openb_pod_list_small`
  (the two node lists would be read together). The tests only check that `convert` can read these
  two; the placements are not compared, since the original simulator's Random does not place the same
  pods the same way twice.

BestFit, with the flags the simulator's `generate_run_scripts.py` gives it, and the fork run with the tie-break setting:

```
# original simulator (8f3d641, code unchanged)
python3 scripts/generate_config_and_run.py -d <dir> -e -b -f <path of openb_pod_list_small> \
  -BestFit 1000 -tune 1.3 -tuneseed 42 --shuffle-pod=true -y <dir>/snapshot/yaml
# fork (0ee7143), BestFit that breaks ties at random
python3 scripts/generate_config_and_run.py -d <dir> -e -b -f <path of openb_pod_list_small> \
  -BestFit 1000 --tie-break random -tune 1.3 -tuneseed 42 --shuffle-pod=true -y <dir>/snapshot/yaml
```

- `original/bestfit/` (8f3d641) and `original/bestfit-random-tie-break/` (the fork): `log.txt` (the time stamps of the lines dropped) and `pod-snapshot.yaml`, each run from a directory that holds only the pod file and the node file of `openb_pod_list_small`. The tests compare `original/bestfit` with the evaluator's BestFit; like `original/random`, `original/bestfit-random-tie-break` is only checked to be convertible.

DotProd, with the flags the simulator's `generate_run_scripts.py` gives it (`-dimext merge -norm max` is the combination of the results that come with the simulator), and the fork run with the tie-break setting:

```
# original simulator (8f3d641, code unchanged)
python3 scripts/generate_config_and_run.py -d <dir> -e -b -f <path of openb_pod_list_small> \
  -DotProd 1000 -gpusel best -dimext merge -norm max -tune 1.3 -tuneseed 42 --shuffle-pod=true -y <dir>/snapshot/yaml
# fork (0ee7143), DotProd that breaks ties at random
python3 scripts/generate_config_and_run.py -d <dir> -e -b -f <path of openb_pod_list_small> \
  -DotProd 1000 -gpusel best -dimext merge -norm max --tie-break random -tune 1.3 -tuneseed 42 --shuffle-pod=true -y <dir>/snapshot/yaml
```

- `original/dotprod/` (8f3d641) and `original/dotprod-random-tie-break/` (the fork): `log.txt` and `pod-snapshot.yaml`, each run from a directory that holds only the pod file and the node file of `openb_pod_list_small`. The tests compare `original/dotprod` with the evaluator's DotProd; `original/dotprod-random-tie-break` is only checked to be convertible. DotProd's score is computed in float64, and the Go compiler fuses a multiply and an add on arm64 (not on amd64): these outputs were written on arm64, and the comparison holds on arm64 only.

GpuPacking, with the flag the simulator's `generate_run_scripts.py` gives it, and the fork run with the tie-break setting:

```
# original simulator (8f3d641, code unchanged)
python3 scripts/generate_config_and_run.py -d <dir> -e -b -f <path of openb_pod_list_small> \
  -GpuPacking 1000 -tune 1.3 -tuneseed 42 --shuffle-pod=true -y <dir>/snapshot/yaml
# fork (0ee7143), GpuPacking that breaks ties at random
python3 scripts/generate_config_and_run.py -d <dir> -e -b -f <path of openb_pod_list_small> \
  -GpuPacking 1000 --tie-break random -tune 1.3 -tuneseed 42 --shuffle-pod=true -y <dir>/snapshot/yaml
```

- `original/gpupacking/` (8f3d641) and `original/gpupacking-random-tie-break/` (the fork): `log.txt` and `pod-snapshot.yaml`, each run from a directory that holds only the pod file and the node file of `openb_pod_list_small`. The tests compare `original/gpupacking` with the evaluator's GpuPacking; `original/gpupacking-random-tie-break` is only checked to be convertible. GpuPacking's score is an integer calculation, so, unlike DotProd's, the comparison does not depend on the architecture.

GpuClustering, with the flag the simulator's `generate_run_scripts.py` gives it, and the fork run with the tie-break setting:

```
# original simulator (8f3d641, code unchanged)
python3 scripts/generate_config_and_run.py -d <dir> -e -b -f <path of openb_pod_list_small> \
  -GpuClustering 1000 -tune 1.3 -tuneseed 42 --shuffle-pod=true -y <dir>/snapshot/yaml
# fork (0ee7143), GpuClustering that breaks ties at random
python3 scripts/generate_config_and_run.py -d <dir> -e -b -f <path of openb_pod_list_small> \
  -GpuClustering 1000 --tie-break random -tune 1.3 -tuneseed 42 --shuffle-pod=true -y <dir>/snapshot/yaml
```

- `original/gpuclustering/` (8f3d641) and `original/gpuclustering-random-tie-break/` (the fork): `log.txt` and `pod-snapshot.yaml`, each run from a directory that holds only the pod file and the node file of `openb_pod_list_small`. The tests compare `original/gpuclustering` with the evaluator's GpuClustering; `original/gpuclustering-random-tie-break` is only checked to be convertible. GpuClustering's score is an integer calculation, so the comparison does not depend on the architecture.

In every log the working directory of the run is written as `/work`.

## Second node list

`openb_pod_list_small/openb_node_list_14_nodes.yaml` (from `source/openb_node_list_14_nodes.csv`) is a
node list of 14 nodes. The original simulator ran it with the same pods and the FGD flags above;
`original/fgd-14-nodes/log.txt` is that log. It exists to check how the original simulator names its
nodes on a list long enough that a wrong rule is unlikely to match by chance.

## Allocation table

`original/fgd/analysis_allo.csv` is what the simulator's own `scripts/analysis.py` (run unchanged from
the root of the simulator, `python3 scripts/analysis.py <dir>`) wrote for that FGD run. The script
reads the experiment directory the simulator wrote, so the log was put back in a directory with the
run's two config files (`cc_*.yaml`, `sc_*.yaml`, which the script only checks for existence) under
the log's original file name. Nothing reads it any more. The integration test holds 0.0369 as a literal: one minus the 96.31% that the simulator's merge rule (the mean of the rows whose arrival rounds to 100, or to 99 to 101 when none does) reads from this table, worked out by hand when the test was written.
