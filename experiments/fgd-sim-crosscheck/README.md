# fgd-sim-crosscheck

FGD を、元のシミュレータ（`hkust-adsl/kubernetes-scheduler-simulator`）と evaluator で同じ入力に流し、2 つの遷移の記録を突き合わせる実験。

## 入力

FGD の公開の変換でできた `openb_pod_list_default` の YAML を `.cache/clusterdata/openb_pod_list_default/` に置く（`openb_node_list_gpu_node.yaml` と `openb_pod_list_default.yaml`）。`--nodes`・`--pods` の既定がここを指す。種は 42、投入量は 1.3 倍。

## 手順

1. evaluator で流す: `go run ./experiments/fgd-sim-crosscheck run --out <evaluator の記録の置き場>`（FGD と名前順を 1 つずつ流す。全トレースで 1 つあたり 16 分ほど。`--schedulers=fgd` のように 1 つに絞れる。`--schedulers=fgd-random-tie-break,alibaba-random` で、同点を乱数で割る FGD と Random を流す。`bestfit`（同点を名前順に割る）と `bestfit-random-tie-break`（同点を乱数で割る）で BestFit を、`dotprod` と `dotprod-random-tie-break` で DotProd を、`gpupacking` と `gpupacking-random-tie-break` で GpuPacking を、`gpuclustering` と `gpuclustering-random-tie-break` で GpuClustering を同じ形で流す。同点を割る乱数と Random の種には `--seed` の値を使う）。名前順は、点を付けずに、ノード名の小さい順に選ぶスケジューラ（`scenarios/alibabanameorder`）で、元のシミュレータが点のプラグインを付けずに流したものに当たる。
2. 元のシミュレータを、FGD は FGD の旗（`-y` で最初の Pod の状態を書き出す）、名前順は `-gpusel best`（点のプラグインを付けない）で流す（commit 8f3d641、コードは変えない）。同点を乱数で割る FGD と Random は、同点の割り方を切り替えられるフォーク（`rihib/kubernetes-scheduler-simulator`）で流す: 同点を乱数で割る FGD は FGD の旗に `--tie-break random` を足し、Random は `-Random 1000 -gpusel random`（同点の割り方は既定）。BestFit は `-BestFit 1000`、DotProd は `-DotProd 1000 -gpusel best -dimext merge -norm max`、GpuPacking は `-GpuPacking 1000`、GpuClustering は `-GpuClustering 1000`（どれも付属の結果の旗。同点を名前順に割るものは 8f3d641 で、乱数で割るものは `--tie-break random` を足してフォークで流す）。旗の全体は `testdata/README.md`。どれも `log-*.log` と `snapshot/yaml/InitSchedule/pod-snapshot.yaml` を得る。
3. 元の側の記録に直す: `convert --log=<log> --snapshot=<pod-snapshot.yaml> --scheduler=<fgd・alibaba-name-order・fgd-random-tie-break・alibaba-random・bestfit・bestfit-random-tie-break・dotprod・dotprod-random-tie-break・gpupacking・gpupacking-random-tie-break・gpuclustering・gpuclustering-random-tie-break のどれか> --original-commit=<commit> --out=<元の記録の置き場>`。`--original-commit` には、流した元のシミュレータの commit を渡す（FGD・名前順・bestfit・dotprod・gpupacking は 8f3d641、同点を乱数で割る FGD・Random・bestfit-random-tie-break・dotprod-random-tie-break・gpupacking-random-tie-break・gpuclustering-random-tie-break はフォークの commit。記録の先頭の行に載る）。
4. 突き合わせる: `compare --evaluator-dir=<evaluator の記録の置き場> --original-dir=<元の記録の置き場>`。Pod ごとに選ばれたノードを順に比べ、食い違いを先頭から出す。
5. 集計する: 各記録を `cmd/fragrate` に通して `aggregate/aggregate.py --report-text=experiments/fgd-sim-crosscheck/report.json` で報告にする。4 つの記録（2 つの環境 × FGD と名前順）に、同点を乱数で割る FGD と Random の 4 つを足した 8 つの記録を 1 つのフォルダに置いて 1 回で流すと、環境ごとの列と、環境ごとのスケジューラの間の差が出る。`report.json` の R1・R2 の行が、割り当てられないGPUの割合の「同点を乱数で割るFGD − FGD」「同点を乱数で割るFGD − Random」を出す。投入量 100% の時点の値は、元の側の FGD も記録から求め、付属の結果の割り当て率とは `1 - 割り当てられないGPUの割合` で照らす。同点を乱数で割ったときの悪化の幅を同点の割合と並べるには、`--tie-rate-dir=<フォルダ>` を足す。フォルダは `<環境>/<名前順のスケジューラのプロファイル>.csv`（例: `evaluator/FGD.csv`、`evaluator/BestFit.csv`）の形に、`cmd/tierate` の出力をそのまま置く。同点の割合を数えられない環境（元のシミュレータ）はフォルダを作らず、その行は空になる。`report.json` の `tie_break` が、名前順と乱数のスケジューラの組と、悪化の幅を求める指標を決める。

同点を乱数で割る FGD・Random・BestFit・DotProd・GpuPacking・GpuClustering の記録は、2 つの環境で乱数の引き方が揃わないので、`compare` で 1 件ずつの一致を求めない（`compare` にかけた結果は、どこから食い違うかを見るのに使える）。

比べ方と、付属の結果と照らす規則は `testdata/README.md` に書いてある。

`dotprod` と `dotprod-random-tie-break` は、元のコードと同じく点を 0〜100 に引き直さない。128 コア・8 GPU より大きいノード（openb の入力には無い）で大きな Pod を置くと点が負になり、kube-scheduler が範囲外の点を断って run が終わらない（`scenarios/alibabadotprod` のパッケージの説明）。

## 同点の割合を数える

`run` に `--scheduler-log-verbosity=10` を付けると、kube-scheduler がプラグインごとの点を行にして標準エラー出力に書く（klog の `v` を run のあいだだけ 10 にする。0 は変えない）。1 回の run の標準エラー出力をファイルに残し、`go run ./cmd/tierate --log=<そのファイル> --scorer=<スケジューラ自身の点のプラグインの名前> --output=<CSV>` にかけると、置いた配置の数、置けるノードが 1 つで点が付かなかった配置の数、最高点のノードが 2 つ以上あった配置の数とその割合（分母は置いた配置のすべて）、最高点のノードの数の中央値が 1 行の CSV に出る。点のプラグインの名前はログの `plugin=` の値で、FGD は `FGDScore`、BestFit は `BestFitScore`、DotProd は `DotProductScore`、GpuPacking は `GpuPackingScore`、GpuClustering は `GpuClusteringScore`。点の合計の行と、同点を割る順位の点（`TieBreakRankHigh`・`TieBreakRankLow`）の行は数えない。ログは 1 つに 1 回の run だけを入れる。Reserve などで失敗して点付けをやり直した Pod は、`Attempting to schedule pod`（V(3)）の行で試行を区切り、置いた試行の点だけで数える。

## 1 つのシードを 1 つのコマンドで流す

`seed` は、手順 1〜5 を 1 つのシードの 24 本（同点を乱数で割らない 7 つ — FGD・名前順・DotProd・GpuClustering・GpuPacking・BestFit・Random — と、割る 5 つ — FGD と 4 つ）について、両方の環境で通す。

```
xc seed --seed=<シード> --out-dir=<出力先> \
  --original-simulator=<8f3d641 のビルド> --fork-simulator=<フォークのビルド> --fork-commit=<フォークの commit> \
  --bin-dir=<xc・fragrate・namerank・tierate をビルドしたフォルダ> [--parallel=4] [--nodes=… --pods=…]
```

- 元のシミュレータの実行ファイルは、`generate_config_and_run.py` の旗をそのまま受け取るもの。旗は付属の結果の旗で、`-tuneseed` だけが `--seed` の値になる。ビルドは入口の外で行う。`--nodes` と `--pods` は同じフォルダに置く（元のシミュレータが 1 つのフォルダから読む）。
- 同時に流す数は `--parallel`（既定 4）。1 本が失敗したら新しい run を始めず、動いている run の終わりを待って終了コード 1 を返す。出力先に前の結果があれば断る（終了コード 2）。
- 流すスケジューラを選ぶ: `--schedulers=<名前,名前,…>`（12 のスケジューラの名前。知らない名前は何も流さずに終了コード 2）と `--only-original-simulator`（元のシミュレータの側だけ流す）。どちらかを付けると、流して元のシミュレータの出力を変換するところで止まり、比較・順位・集計には進まない（24 本が揃わないため）。フォークだけ直したあとに、同点を乱数で割る 5 本だけを流し直すときに使う。
- 出力先: `machine.txt`（流した計算機）、`log/`、`evaluator/<名前>/`・`original/<名前>/`・`original-records/<名前>/`、`compare.txt`・`record-match.json`（乱数を使わない 6 つの 2 つの環境の記録の一致。食い違いは結果で、終了コードは変えない）、`rank/`（FGD・Random・4 つの名前の順の順位）、`tie-rates/`（スコアをログに出した 5 本の同点の割合）、`all-records/`・`all-frag/`、`report/report.md` と `report/seed-result.json`（シードを並べる集計が読む）。
- シードを並べる: シードごとの `report/seed-result.json` を `uv run aggregate/aggregate.py seed-summary --seed-result <ファイル> …（シードごとに 1 回）--output-dir <出力先> [--expected-seeds 42,43,… --report-text <題名と結果の限界の JSON>]` で並べると、指標・悪化の幅・名前の順位の平均・同点の割合を、シードごとの値と平均・最小・最大で `seed-summary.md` に書く。記録が食い違ったシードの値は並べるが、平均・最小・最大には入れない。
- スコアをログに出して流す evaluator の run（FGD と同点を名前順に割る 4 つ）のログは、同点を数えたあとに gzip で圧縮して残す（圧縮前は 1 本約 5 GB）。
