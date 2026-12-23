# Azure CycleCloud の Slurm で Spot ジョブを標準機能で再実行する

通常の CPU VM を使う `htc` とは別に、Spot VM 専用の `htcspot` パーテーションを作ります。利用者は、いつもの `sbatch` に投入先と `--requeue` を指定するだけです。

```bash
sbatch --partition=htcspot --requeue ./demo-workload.sh
```

Slurm が実行中の VM の Eviction をノード障害として処理すると、ジョブは**同じ Job ID のまま**キューに戻ります。次のノードが確保されると、バッチスクリプトは**先頭から**実行されます。Python の監視、Cluster-Init の追加、ジョブアカウンティング、追加の Azure リソースは不要です。投入が済めば SSH 端末を閉じても構いません。

> **標準機能の範囲**：[`--requeue`](https://slurm.schedmd.com/sbatch.html#OPT_requeue) は Azure の Eviction 記録を照合しません。Spot Eviction 以外のノード障害や Slurm のプリエンプションでも、構成によっては再実行されます。`spot-retry.ini` は読みません。[`MaxBatchRequeue`](https://slurm.schedmd.com/slurm.conf.html#OPT_MaxBatchRequeue) はクラスタ全体の設定で、`htcspot` の Eviction を「最大3回」に制限する設定ではありません。

## Step 1. 前提を確認する

- **クラスタ管理者**：検証用クラスタを用意します。以下は [CycleCloud Slurm プロジェクト 4.x](https://learn.microsoft.com/azure/cyclecloud/slurm-4?view=cyclecloud-8) の構成例です。
- **Azure 管理者**：`htc` が使う CPU VM の SKU を確認します。同じ SKU を対象リージョンで Spot として使えること、Spot の vCPU クォータに VM 1 台分以上の空きがあることを確認します。クォータに空きがあっても、実際の Spot 容量は保証されません。
- **ジョブ投入者**：Scheduler またはログインノードに通常ユーザーで接続できること、作業ディレクトリが計算ノードからも同じパスで見えることを確認します。ログや成果物は VM のローカルディスクではなく、共有領域に保存します。

## Step 2. テンプレートから `htcspot` を作る

すでに `htcspot` を作成済みなら、手順 4 の確認から進めます。

1. 管理端末で、現在のクラスタに使ったテンプレートの原本を用意し、コピーを `modified-slurm.txt` として編集します。
2. 対象の `[cluster ...]` 内で、既存の `[[nodearray htc]]` と同じ階層に次を追加します。

   ```ini
   [[nodearray htcspot]]
   Extends = htc
   Interruptible = true
   MaxPrice = -1

       [[[configuration]]]
       slurm.partition = htcspot
       slurm.default_partition = false
   ```

   `Extends = htc` で VM サイズ、イメージ、ノード数の上限を継承します。`Interruptible = true` は [`htcspot` を Spot にする設定](https://learn.microsoft.com/azure/cyclecloud/how-to/use-spot-instances?view=cyclecloud-8)です。通常 VM 用の `htc` を維持するなら、CycleCloud の編集画面で **HTC Spot** はオフのままにします。`MaxPrice = -1` は価格上限による Eviction を避けますが、容量都合の Eviction は防げません。
3. 停止済みの**検証クラスタ**に反映します。`slurm-lab` は実際のクラスタ名に、`-c slurm` はテンプレート内の `[cluster ...]` の名前に置き換えます。`-f` に渡すのは追加ブロックだけでなく**編集済みテンプレート全体**です。`-p` には既存の設定値をエクスポートした JSON を渡します。この JSON は公開リポジトリに入れません。

   ```bash
   umask 077
   cyclecloud export_parameters slurm-lab > slurm-lab-parameters.json
   cyclecloud import_cluster slurm-lab -c slurm -f ./modified-slurm.txt \
     -p ./slurm-lab-parameters.json --force
   cyclecloud start_cluster slurm-lab
   ```

   稼働中のクラスタへの反映は [CycleCloud の公式手順](https://learn.microsoft.com/azure/cyclecloud/slurm-4?view=cyclecloud-8#make-cluster-changes)を参照してください。`azslurm scale` は `slurmctld` を再起動するため、稼働中のジョブへの影響を確認します。自動生成される `azure.conf` は直接編集しません。
4. Scheduler で `htc` と `htcspot` が別々に表示されることを確認します。`idle~` は、VM がまだ起動していないノード枠です。

   ```bash
   sinfo
   scontrol show partition htcspot
   ```

   `htcspot` が表示されない場合は、管理者が `azslurm partitions` で生成結果を確認します。`no capacity` が出る場合は、Spot vCPU クォータ、ノード配列の上限、対象 SKU の設定を確認します。

## Step 3. 一般ユーザー：`sbatch` で投入する

1. 自分の共有作業ディレクトリに [demo-workload.sh](./demo-workload.sh) を置き、そのディレクトリで次を実行します。管理者権限は不要です。

   ```bash
   sbatch --partition=htcspot --requeue --open-mode=append ./demo-workload.sh
   ```

   `--open-mode=append` は、同じジョブが再実行されたときに標準出力を上書きせず追記するための指定です。実際の処理を投入するなら、最後のファイル名を自分のバッチスクリプトに置き換えます。CPU 数やメモリなどは従来どおり `#SBATCH` で指定できます。
2. `Submitted batch job 123` と表示されたら、`123` が Job ID です。実際の ID に置き換えて状態を確認します。

   ```bash
   JOB_ID=123
   squeue -j "$JOB_ID" -o '%.18i %.12P %.14T %R'
   scontrol -o show job "$JOB_ID"
   ```

   `Partition=htcspot`、`Requeue=1` を確認します。`PENDING` は実行待ち、`RUNNING` は実行中です。`--requeue` を明示しているので、この検証のためにクラスタ全体の [`JobRequeue`](https://slurm.schedmd.com/slurm.conf.html#OPT_JobRequeue) を変更する必要はありません。
3. まずは Eviction を起こさず、`slurm-123.out` に `Workload completed` が出ることを確認します。検証ジョブは実行開始から約10分で終了します。ジョブアカウンティングが無効な場合、終了直後の状態は `scontrol` で確認できますが、終了レコードが消えた後は参照できません。

## Step 4. 管理者：模擬 Eviction で再実行を確認する

> 模擬 Eviction でも VM は停止します。ほかのジョブを巻き込まないよう、**検証専用クラスタの Spot VM** で実行してください。

1. Step 3 と同じコマンドで**新しい検証ジョブ**を投入します。`RUNNING` になり、ジョブログに `Ready for the eviction test` が出たら、`scontrol -o show job "$JOB_ID"` で割り当て先の `NodeList`、現在の `Restarts`、`Requeue=1` を確認します。`JOB_ID` は今回の ID に更新してください。CycleCloud のノード一覧から対応する Azure VM を照合し、優先度が `Spot` であることを確認します。
2. Azure CLI を使える管理端末で、対象 VM に対する `simulateEviction` の権限を持つアカウントを使います。対象が `Microsoft.Compute/virtualMachines` の VM（Flexible VMSS の VM リソースも含む）なら、[VM の模擬 Eviction](https://learn.microsoft.com/azure/virtual-machines/linux/spot-cli#simulate-an-eviction)を実行します。`RESOURCE_GROUP` と `VM_NAME` には照合した VM の値を設定します。

   ```bash
   az vm simulate-eviction --resource-group "$RESOURCE_GROUP" --name "$VM_NAME"
   ```

   Uniform VMSS のインスタンスなら、`INSTANCE_RESOURCE_ID` に照合したインスタンスの完全なリソース ID を設定し、[VMSS インスタンスの模擬 Eviction API](https://learn.microsoft.com/rest/api/compute/virtual-machine-scale-set-vms/simulate-eviction)を使います。

   ```bash
   az rest --method post \
     --url "https://management.azure.com${INSTANCE_RESOURCE_ID}/simulateEviction?api-version=2026-04-01"
   ```
3. Scheduler で**同じ Job ID** を確認します。`Restarts` が増えれば Slurm がジョブをキューに戻したことを確認できます。Spot 容量が取れるまで `PENDING` のままになることがあります。手動で `sbatch` を打ち直す必要はありません。

   ```bash
   squeue -j "$JOB_ID" -o '%.18i %.12P %.14T %R'
   scontrol -o show job "$JOB_ID"
   ```
4. 再び `RUNNING` になったら、同じ `slurm-<Job ID>.out` に `Ready for the eviction test` がもう一度出ることを確認します。最後まで動かし、`Workload completed` が追記されれば検証完了です。`Restarts` が増えずに `NODE_FAIL` で終了した場合は、`Requeue=1` を確認し、CycleCloud のイベントログと `slurmctld` のログを照合します。

## 運用に入れる前に

- 再実行は処理の途中から再開するわけではありません。長時間ジョブは共有ストレージにチェックポイントを書き、再起動時に読み込めるようにします。成果物の上書きや外部への二重書き込みにも注意します。
- 旧方式を導入済みでも、標準方式では `spot-retry.py`、`spot-retry.ini` は使いません。**旧監視コマンドと標準方式を同じジョブに併用しません。** Cluster-Init から旧方式を外す場合は、追加した `slurm-spot-retry` の割り当てだけを外し、既存の `slurm:scheduler` は残します。
