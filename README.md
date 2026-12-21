# Azure CycleCloud の Slurm で A100 Spot ジョブを再投入する

Azure CycleCloud で起動した Ubuntu の Slurm クラスタに、通常 VM を使う `gpu` とは別に、Spot VM 専用の `gpuspot` パーテーションを作ります。さらに、実行中の Spot Eviction では上限付きでジョブを再投入し、GPU が使えるようになるまでの待ち時間には別の上限を設けます。

パーテーションは Slurm のジョブの投入先です。CycleCloud は、その投入先に対応する VM のグループ（ノード配列）を管理します。`gpuspot` はクラスタ起動時に構成されますが、GPU VM 自体は通常、ジョブからの要求に応じて起動します。

## この記事で実装する動作

| 状況 | 動作 |
|---|---|
| VM 上で GPU を確認し、ジョブが正常終了した | 終了。再投入もメール送信もしない |
| 実行を開始した試行に Azure の `Preempt` 記録があり、Slurm が `NODE_FAIL` を記録した | 残り回数があれば、同じスクリプトを `gpuspot` に再投入。新しい Slurm Job ID が付く |
| 初回と再投入 3 回がすべて上記の条件で中断した | 4 回目の中断で終了し、投入者にメール。5 回目は投入しない |
| GPU を使える状態にならないまま設定時間を過ぎ、`job_cancel_if_spotvm_not_acquired = yes` | キャンセルし、終了を確認して投入者にメール。Eviction の再投入枠は使わない |
| 同じ待ち時間を過ぎたが、設定が `no` | この機能ではキャンセルもメール送信もせず待機を続ける |
| アプリのエラー、手動キャンセル、あるいは Azure の証跡がないノード障害 | Eviction とみなさず、再投入しない |

ここでいう **GPU の獲得待ち**は、各 `sbatch` が受理されてから、計算ノードで `nvidia-smi` が GPU を確認し、バッチが処理開始を宣言するまでです。キュー待ち、VM の確保、OS や Slurm の起動を含みます。Azure の容量不足だけを判定するタイマーではありません。たとえば、優先度やジョブの保留でも同じ時間を消費します。既定の確認間隔は 5 秒なので、判定は秒単位で厳密ではありません。

このサンプルは **単一クラスタ、単一ノード、GPU 1 枚、ジョブ配列なし**が対象です。ユーザーが自分のジョブを投入、監視する仕組みで、通常の `sbatch` や既存の `gpu` には影響しません。Slurm 自体の requeue（同じ Job ID で再開）は使いません。`spot_retry = 3` の `3` は初回を含まない再投入回数です。

## Step 1. 前提を確認する

- **CycleCloud 管理者**：検証用クラスタ、または既存環境と分離した複製を用意します。以下のテンプレート操作は [CycleCloud Slurm プロジェクト 4.x](https://learn.microsoft.com/azure/cyclecloud/slurm-4?view=cyclecloud-8) 向けです。CycleCloud 本体、Slurm プロジェクト、Slurm 本体のバージョンは別々なので記録してください。Slurm 本体は `sinfo --version` で確認できます。
- **Azure 管理者**：対象サブスクリプションとリージョンで `Standard_NC24ads_A100_v4` を利用できるか、Spot の vCPU クォータが VM 1 台分（24 vCPU）以上か確認します。SKU が表示され、クォータに空きがあっても、実際の Spot 容量は保証されません。
- **Slurm 管理者**：[ジョブ会計](https://learn.microsoft.com/azure/cyclecloud/slurm-4-operations?view=cyclecloud-8#configure-slurm-job-accounting)を有効にし、終了後のジョブを投入者が `sacct` で読めるようにします。`AccountingStorageType = accounting_storage/slurmdbd` は `scontrol show config` で確認できます。構成値だけでなく、Step 4 で終了ジョブが記録されることも確認します。
- **ジョブ投入者**：Spot ではないログインノードを使います。ログインノードと計算ノードの両方に `python3`（3.8 以降）と Bash があり、共有ホームなどが**同じ絶対パス**で見えることを確認します。共有ファイルシステムには、クライアント間で排他的なシンボリックリンク作成とファイル名の置換が正しく働く必要があります。VM の `/tmp` やローカルディスクは使いません。

この記事で使う正式な SKU 名は [`Standard_NC24ads_A100_v4`](https://learn.microsoft.com/azure/virtual-machines/sizes/gpu-accelerated/nca100v4-series) です。A100 80 GB を 1 枚搭載します。`NC24_A100_v4` はテンプレートに指定しないでください。

## Step 2. テンプレートから `gpuspot` を作る

1. CycleCloud CLI を構成済みの管理端末で、**稼働中の環境と同じ Slurm プロジェクトのリリース**からテンプレートを用意します。既存のクラスタがカスタムテンプレートを使っているなら、その原本を使います。元のテンプレートとパラメーターをバックアップし、リポジトリにはパラメーターのエクスポートを含めません。
2. 対象の `[cluster ...]` 内で、既存 `[[nodearray gpu]]` と同じ階層に以下を追記します。既に `gpuspot` があるなら定義を追加せず、既存のブロックと照合してください。

   ```ini
   [[nodearray gpuspot]]
   Extends = gpu
   MachineType = Standard_NC24ads_A100_v4
   MaxCoreCount = 24
   Interruptible = true
   MaxPrice = -1

     [[[configuration]]]
     slurm.partition = gpuspot
   ```

   `Extends = gpu` はイメージや GPU ノードの構成を引き継ぐための指定です。カスタムテンプレートでは GPU ドライバー、GRES（Slurm が管理する GPU リソース）、継承元のコア下限なども確認します。`MaxCoreCount = 24` はこの例では最大 1 台です。`Interruptible = true` が [CycleCloud で Spot を選ぶ設定](https://learn.microsoft.com/azure/cyclecloud/how-to/use-spot-instances?view=cyclecloud-8)です。`MaxPrice = -1` は価格上限による Eviction を避ける設定で、無料になるわけでも、容量都合の Eviction を防げるわけでもありません。
3. 停止済みの**検証対象**のクラスタに反映します。例の `slurm-lab` は実際の検証クラスタ名、`slurm` はテンプレート内の `[cluster ...]` の名称に置き換えます。`--force` は既存定義を更新するので、本番では変更管理に従ってください。

   ```bash
   umask 077
   cyclecloud export_parameters slurm-lab > slurm-lab-parameters.json
   cyclecloud import_cluster slurm-lab -c slurm -f ./modified-slurm.txt \
     -p ./slurm-lab-parameters.json --force
   cyclecloud start_cluster slurm-lab
   ```

   起動済みクラスタへの適用は公式の[クラスタ変更手順](https://learn.microsoft.com/azure/cyclecloud/slurm-4?view=cyclecloud-8#make-cluster-changes)を参照してください。スケジューラで実行する `azslurm scale` には `slurmctld` の再起動が含まれます。自動生成される `azure.conf` を直接編集しても、次の生成で失われます。
4. ログインノードに SSH 接続し、`gpu` と `gpuspot` が別に存在することを確認します。

   ```bash
   sinfo -o '%P %a %D %t %G'
   scontrol show partition gpu
   scontrol show partition gpuspot
   ```

   `gpuspot` のノードが未起動でも異常ではありません。VM の優先度が本当に `Spot` かどうかは Step 4 で CycleCloud と Azure の両方を確認します。

## Step 3. 投入者のメールとジョブ監視を準備する

ログインノードは、組織で許可された SMTP リレーへ送信できる、`/usr/sbin/sendmail` 互換のメール転送エージェント（MTA）を使います。未構成ならクラスタ管理者が設定します。Azure の VM からインターネットへ直接 TCP 25 が使えるとは限りません。[Azure の SMTP 接続制限](https://learn.microsoft.com/azure/virtual-network/troubleshoot-outbound-smtp-connectivity)を確認し、組織で認められた認証付きリレーなどを使ってください。認証情報をジョブスクリプトや Git に入れないでください。

実際の投入ユーザーでメールを送り、受信まで確認します。送信コマンドが成功しても、MTA が受け付けただけで受信を保証しません。届かなければ、MTA のキュー、リレー側のログ、迷惑メールを確認します。

```bash
EMAIL='your-address@example.org'  # 自分のメールアドレスに置き換える
printf 'To: %s\nSubject: Slurm mail smoke test\n\nSent from the Slurm login host.\n' \
  "$EMAIL" | /usr/sbin/sendmail -oi -t
```

[spot-retry.py](./spot-retry.py)、[spot-retry.ini](./spot-retry.ini)、[demo-workload.sh](./demo-workload.sh) を共有ホーム上の一つのディレクトリに置き、そのディレクトリへ移動します。管理者権限は不要です。設定は起動時に読み込み、実行中にファイルを書き換えてもその実行には反映されません。

```ini
[spot]
spot_retry = 3
spot_wait_seconds = 900
job_cancel_if_spotvm_not_acquired = yes
```

`spot_retry = 0` なら Eviction 時の再投入はなく、初回の Eviction で通知します。`spot_wait_seconds = 900` は試行ごとに 15 分です。`--email` には投入者自身のメールアドレスを指定します。運用サービスに組み込む場合は、自由入力ではなく組織のユーザー情報と宛先をひも付けてください。

### 再投入とキャンセルの仕組み

1. ログインノードの監視プロセスが `--partition=gpuspot --gres=gpu:1 --no-requeue` 付きで投入します。会計から終了状態を確認してから次を投入するため、同じ試行を監視側のポーリングだけで二重に投入することはありません。管理者設定や別の自動化で requeue していないことは、検証時に `scontrol show job` の `Requeue=0` と複数試行の Job ID で確認します。
2. 計算ノード側は GPU を確認し、共有ディレクトリに `gate -> ready` というリンクを作ってから処理を開始します。待ち時間を超えた監視側は `gate -> expired` の作成に成功したときだけ `scancel` します。同じ場所のリンクは一方しか作れないため、キャンセルが勝った後に本処理が始まったり、開始が勝ったジョブを待ち時間超過でキャンセルしたりしません。単に `squeue` で状態を見てから `scancel` する方式だと、その間に処理が開始し得ます。期限時に VM が起動中でもキャンセルの対象です。
3. 実行中は計算ノードから Azure の [Scheduled Events](https://learn.microsoft.com/azure/virtual-machines/linux/scheduled-events) を約 2 秒間隔で読みます。同じグループの別 VM 向けのイベントも届くため、`Resources` に自 VM の IMDS `compute.name` が含まれる `Preempt` だけを記録します。`preempt.json` は試行ごとの共有ディレクトリに保存します。CycleCloud 自身もイベントを読むため、このサンプルは **GET のみ**で、イベントを承認しません。
4. 監視側は同じ Job ID の `preempt.json` と Slurm の `NODE_FAIL` の両方がある場合だけ再投入します。Slurm の `PREEMPTED` は Azure の `Preempt` とは別で、Slurm のスケジューリングポリシーでも起こり得ます。正常終了は、直前に `Preempt` が記録されていても成功です。

**制約**：Azure の `Preempt` はベストエフォートです。通知が届かない、VM 停止までに共有ストレージへ書けない、利用中の構成で Slurm が `NODE_FAIL` 以外を記録する、といった場合は自動再投入しません。まず CycleCloud のイベントログと Slurm 会計を突き合わせてください。Eviction の見逃しを許容できないなら、VM の外で [CycleCloud の Event Grid イベント](https://learn.microsoft.com/azure/cyclecloud/how-to/event-grid)を永続化し、VM と Slurm ジョブの割り当てを照合する仕組みを別途設計します。`NODE_FAIL` だけで Eviction とみなすと、別のノード障害でも再投入されます。

## Step 4. まず Eviction なしで動かす

検証クラスタのログインノードで実行します。SSH の切断で監視を止めないよう、必要なら `tmux new -s spot-test` で作ったセッション内で実行してください。`tmux` はログインノードの再起動には耐えません。

```bash
umask 077
python3 -u ./spot-retry.py --config ./spot-retry.ini \
  --work-root "$PWD/runs" --email "$EMAIL" ./demo-workload.sh
```

1. 画面に出る `job=` の値を控え、別セッションで `JOB_ID` に設定します。`squeue` は実行中や待ち中、`sacct` は終了後の確認に使います。

   ```bash
   JOB_ID=123  # 実際の Job ID に置き換える
   squeue -j "$JOB_ID" -o '%.18i %.12P %.14T %R'
   scontrol show job "$JOB_ID"
   sacct -X -j "$JOB_ID" -o JobID,Partition,State,ExitCode,NodeList
   ```
2. `Partition=gpuspot`、`Requeue=0`、割り当て先のノード名を確認します。CycleCloud のノード一覧から対応する Azure リソースを見つけ、Azure 側で VM サイズが `Standard_NC24ads_A100_v4`、優先度が `Spot` であることを確認します。名前が似ているだけの別 VM を選ばないでください。
3. `runs/spot-…/attempt-0/slurm-<Job ID>.out` に A100 と `Ready for the eviction test` が出力されます。約 10 分後、`COMPLETED`、`ExitCode=0:0`、`outcome=success` を確認します。`attempt-1` は作られず、通知はありません。

## Step 5. Azure の Eviction を模擬する

> **検証専用の Spot VM で実行してください。** 模擬 Eviction も VM の稼働を止め、同じ VM 上の処理に影響します。Slurm の `scancel` や Azure の手動停止は `Preempt` の検証になりません。

1. Step 4 と同じように投入し、ジョブログが `Ready for the eviction test` になってから、対象の VM と Job ID を照合します。
2. Azure CLI を使える管理端末で、必要な `simulateEviction` 権限を持つアカウントを使います。Azure リソースが `Microsoft.Compute/virtualMachines` の VM（Flexible VMSS の VM リソースも含む）なら、[VM の模擬 Eviction](https://learn.microsoft.com/azure/virtual-machines/linux/spot-cli#simulate-an-eviction)を実行します。

   ```bash
   az vm simulate-eviction --resource-group "$RESOURCE_GROUP" --name "$VM_NAME"
   ```

   Azure リソース ID が `/virtualMachineScaleSets/<名前>/virtualMachines/<インスタンスID>` で終わる Uniform VMSS のインスタンスなら、[VMSS VM の模擬 Eviction API](https://learn.microsoft.com/rest/api/compute/virtual-machine-scale-set-vms/simulate-eviction)を使います。`INSTANCE_RESOURCE_ID` には Azure で照合したインスタンスの完全なリソース ID を指定します。

   ```bash
   az rest --method post \
     --url "https://management.azure.com${INSTANCE_RESOURCE_ID}/simulateEviction?api-version=2026-04-01"
   ```

   API の成功は Slurm の終了やメール受信を意味しません。次の手順で別々に確認します。
3. CycleCloud のイベントログ、`attempt-0/preempt.json` の `job`、`vm`、`event.EventId`、`sacct` の `NODE_FAIL` を確認します。その後、ログに `retry=1/3` と**異なる Job ID**が出れば初回の再投入は成功です。再投入した試行は別の VM に割り当てられ得るので、次の操作前に最新の割り当てを確認します。
4. 再投入後の試行をそのまま完走させ、通知なしで成功することを確認します。上限を検証する場合は新たに投入し、初回と再投入 3 回のすべてについて、VM 上で `Ready for the eviction test` を確認した直後に上記操作を繰り返します。期待値は **異なる Job ID が合計 4 個**、`attempt-0` から `attempt-3` まで、`attempt-4` はなし、件名 `[Slurm] Spot retries exhausted` のメールが 1 通です。再投入先の容量が取れず、先に GPU 待ち上限に達した場合は上限テスト未完了です。GPU 待ちの通知と混同しないでください。

## Step 6. GPU の待ち時間超過を検証する

Azure の容量不足は任意に再現できないため、まず**保留ジョブ**で待機判定だけを再現します。既存のキューや VM を停止する必要はありません。

1. [spot-retry.ini](./spot-retry.ini) を検証用にコピーし、`spot_wait_seconds = 30`、`job_cancel_if_spotvm_not_acquired = yes` に設定します。`spot_retry = 3` は変更しません。

   ```bash
   python3 -u ./spot-retry.py --config ./spot-retry-test.ini \
     --work-root "$PWD/runs" --email "$EMAIL" --hold ./demo-workload.sh
   ```
2. `squeue` でジョブが `PENDING` であることを確認します。投入受理から約 30 秒と監視間隔以内を目安に `scancel` が実行されます。会計反映には別途時間がかかります。`sacct` で `CANCELLED`、実行ログで `outcome=gpu-wait`、再投入なし、件名 `[Slurm] GPU wait expired` のメールが 1 通であることを確認します。
3. `job_cancel_if_spotvm_not_acquired = no` で繰り返します。30 秒と監視間隔を過ぎても `PENDING` のままで、自動キャンセルも通知もありません。確認後は `scancel "$JOB_ID"` で**今回の**保留ジョブだけを取り消します。必要なら `--hold` を外して VM 起動が遅い検証環境でも試します。待ち時間超過時に `gate` が `expired` ならワークロードが始まらないこと、`ready` なら待ち時間超過でキャンセルされないことを確認します。
4. 負の対照として、Eviction せずに `exit 1` で終わるワークロードを投入します。`FAILED`、`outcome=other-failure`、再投入なし、上記 2 種類の通知なしが期待値です。

GitHub にあるサンプルのロジックだけを、Azure や Slurm がない環境で確認する場合は `python3 -B -m unittest -v test_spot_retry.py` を実行します。これは模擬入力の検証です。上記の VM 停止、会計記録、メール受信は実機で別途確認してください。

## 運用に入れる前に

- 再投入はバッチの**先頭から**実行します。長時間の処理は共有ストレージにチェックポイントを保存し、次の試行で読み込ませます。途中まで書いた成果物の上書きや外部サービスへの二重書き込みを避ける設計が必要です。
- 監視を中断しても投入済みジョブは残り得ます。`squeue -u "$USER" -p gpuspot` と実行ディレクトリを確認してから、必要な Job ID だけをキャンセルします。サンプルは監視プロセスの異常終了から自動復元しません。安易に自動起動すると二重投入になり得るため、常時運用にはジョブ管理状態と通知を永続化する仕組みを用意してください。
- 検証後は保留中、実行中のジョブを確認し、専用の検証クラスタは不要になった時点で停止または廃止します。GPU VM のほか、スケジューラ、共有ストレージ、会計 DB も課金対象になり得ます。検証ログを公開するときは、メールアドレス、サブスクリプション ID、リソース名、内部ホスト名を除いてください。
