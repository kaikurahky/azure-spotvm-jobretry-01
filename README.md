# Azure CycleCloud の Slurm クラスタで再実行を有効にする

通常の CPU VM を使う `htc` とは別に、Spot VM 専用の `htcspot` パーテーションを作ります。利用者は、いつもの `sbatch` に投入先と `--requeue` を指定します。

```bash
sbatch --partition=htcspot --requeue ./demo-workload.sh
```

Slurm が実行中の VM の Eviction をノード障害として処理すると、ジョブは**同じ Job ID のまま**キューに戻ります。次のノードが確保されると、バッチスクリプトは**先頭から**実行されます。再実行回数を抑える場合は、管理者が Step 5 の監視を Scheduler に設定します。利用者によるジョブスクリプトの変更、Python、ジョブアカウンティング、追加の Azure リソースは不要です。投入が済めば SSH 端末を閉じても構いません。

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

## Step 5. 管理者：Scheduler で再実行回数を制御する

`htcspot` の通常のバッチジョブを定期的に確認します。`Restarts` が設定値に達したら、Slurm の [`scontrol update ... Requeue=0`](https://slurm.schedmd.com/scontrol.html#OPT_Requeue) で、そのジョブの次回以降の自動 requeue を無効にします。設定値が `3` なら、初回は数えず、**3回目の再実行は止めません**。`htc` やクラスタ全体の `JobRequeue` は変更しません。この例では、ジョブ配列、異種ジョブ、複数のパーテーションを指定したジョブは対象外です。

> **厳密な上限ではありません。** 監視で設定を変更する前に再度 Eviction されると、4回目の requeue が先に起きることがあります。監視はすでにキューに戻ったジョブを取り消しません。また、`Restarts` には Eviction 以外の再実行も含まれます。この方式は、Azure の Eviction だけを数えたり、4回目のキュー戻しを確実に防いだりするものではありません。

### 5.1 Scheduler に設定ファイルと監視スクリプトを置く

以下は Ubuntu の **Scheduler ノードだけ**で実行します。旧方式の Cluster-Init は不要です。

1. `command -v squeue scontrol` でコマンドの場所を確認します。次のコマンドで `JOBID`、`PARTITION`、`BATCH_FLAG`、`REQUEUE`、`RESTART_COUNT` の列が表示されることを確認します。`RESTART_COUNT` が `scontrol show job` の `Restarts` に相当します。

   ```bash
   squeue --local --partition=htcspot \
     --Format='JobArrayID:32,Partition:32,BatchFlag:12,Requeue:12,RestartCnt:16'
   ```

2. `sudo -A -e /etc/htcspot-requeue-limit` で設定ファイルを作り、**数字だけを1行**書いて保存します。指定できる値は `1` から `99999` です。

   ```text
   3
   ```

3. `sudo -A -e /usr/local/sbin/htcspot-requeue-limit` で次のスクリプトを保存します。

   ```bash
   #!/bin/bash
   set -eu

   config=/etc/htcspot-requeue-limit
   if ! limit=$(cat -- "$config"); then
     printf 'Cannot read %s\n' "$config" >&2
     exit 1
   fi
   if [[ ! $limit =~ ^[1-9][0-9]{0,4}$ ]]; then
     printf '%s must contain an integer from 1 to 99999\n' "$config" >&2
     exit 1
   fi

   if ! jobs=$(squeue --local --noheader --partition=htcspot \
     --states=PENDING,CONFIGURING,RUNNING,SUSPENDED \
     --Format='JobArrayID:32,Partition:32,BatchFlag:12,Requeue:12,RestartCnt:16'); then
     printf 'Failed to query the htcspot queue\n' >&2
     exit 1
   fi

   status=0
   while read -r job_id partition batch requeue restarts; do
     [[ -n $job_id && $partition == htcspot ]] || continue
     [[ $job_id =~ ^[0-9]+$ ]] || continue
     if [[ ! $batch =~ ^[0-9]+$ || ! $requeue =~ ^[01]$ || ! $restarts =~ ^[0-9]+$ ]]; then
       printf 'Unexpected squeue output for job %s\n' "$job_id" >&2
       status=1
       continue
     fi
     if (( batch > 0 && requeue == 1 && restarts >= limit )); then
       if scontrol update "JobId=$job_id" Requeue=0; then
         printf 'Disabled requeue for job %s: Restarts=%s, limit=%s\n' \
           "$job_id" "$restarts" "$limit"
       else
         printf 'Failed to disable requeue for job %s\n' "$job_id" >&2
         status=1
       fi
     fi
   done <<< "$jobs"
   exit "$status"
   ```

   監視は管理者権限で動かすため、設定ファイルとスクリプトを一般ユーザーが書き換えられないようにします。

   ```bash
   sudo -A chown root:root /etc/htcspot-requeue-limit /usr/local/sbin/htcspot-requeue-limit
   sudo -A chmod 0644 /etc/htcspot-requeue-limit /usr/local/sbin/htcspot-requeue-limit
   ```

### 5.2 systemd で定期実行する

1. `sudo -A -e /etc/systemd/system/htcspot-requeue-limit.service` で次を保存します。手順 5.1 で `squeue` や `scontrol` が別のディレクトリにあった場合は、そのディレクトリを `PATH` に追加します。

   ```ini
   [Unit]
   Description=Disable automatic requeue at the htcspot restart limit

   [Service]
   Type=oneshot
   Environment=PATH=/usr/local/bin:/usr/bin:/bin
   ExecStart=/bin/bash /usr/local/sbin/htcspot-requeue-limit
   ```

2. `sudo -A -e /etc/systemd/system/htcspot-requeue-limit.timer` で次を保存します。初回の実行後は、前の監視処理が終了してから10秒後に実行します。

   ```ini
   [Unit]
   Description=Check the htcspot restart limit periodically

   [Timer]
   OnActiveSec=10s
   OnUnitInactiveSec=10s
   AccuracySec=1s

   [Install]
   WantedBy=timers.target
   ```

3. まず手動で1回実行してエラーがないことを確認し、タイマーを有効にします。サービスが `oneshot` なので、処理の合間に停止状態と表示されるのは正常です。定期実行の状態はタイマーで確認します。

   ```bash
   sudo -A systemctl daemon-reload
   sudo -A systemctl start htcspot-requeue-limit.service
   sudo -A systemctl enable --now htcspot-requeue-limit.timer
   systemctl list-timers htcspot-requeue-limit.timer
   sudo -A journalctl -u htcspot-requeue-limit.service -n 20 --no-pager
   ```

### 5.3 上限の動作を検証する

1. 検証クラスタに Step 3 のコマンドで新しいジョブを投入します。`JobRequeue=1` のクラスタでは、利用者は `sbatch --partition=htcspot ./demo-workload.sh` でも投入できます。検証では、再実行のたびにログを残すため、Step 3 の `--open-mode=append` 付きのコマンドを使います。
2. VM を停止せずに監視を検証するには、Scheduler の管理者が、検証ジョブが `RUNNING` であることを確認してから、次の操作を**1回ずつ**行います。`JOB_ID` には今回の検証ジョブの ID を設定します。`scontrol requeue` は対象ジョブの現在の実行を中断します。

   ```bash
   sudo -A scontrol requeue "$JOB_ID"
   scontrol -o show job "$JOB_ID"
   ```

   同じ Job ID が再び `RUNNING` になってから次の操作を行います。上限が `3` なら、`Restarts=1` と `Restarts=2` では `Requeue=1` のままです。`Restarts=3` では次の監視実行を待ち、`Requeue=0` に変わることを確認します。サービスのログには `Disabled requeue for job ...` が出ます。
3. **`Restarts=3`、`Requeue=0`、`RUNNING` を確認した後**、Step 4 の方法で、現在割り当てられている検証用 Spot VM に模擬 Eviction を行います。Slurm が障害を検知した後、同じ Job ID が `NODE_FAIL` で終了し、`Restarts=4` にならないことを確認します。アカウンティングなしの環境では、終了レコードが消える前に `scontrol` で確認してください。上限到達後の確認に `scontrol requeue` を使うと、管理者による手動操作の検証になり、自動 requeue が止まったことは確認できません。

上限を変更する場合は `/etc/htcspot-requeue-limit` を編集します。次回の監視で読み直すため、サービスの再起動は不要です。ただし、すでに `Requeue=0` にしたジョブは自動で `1` に戻りません。監視を停止するには `sudo -A systemctl disable --now htcspot-requeue-limit.timer` を実行します。Scheduler を再作成する場合は、この設定ファイル、スクリプト、systemd ユニットを再配置してください。

## 運用に入れる前に

- 再実行は処理の途中から再開するわけではありません。長時間ジョブは共有ストレージにチェックポイントを書き、再起動時に読み込めるようにします。成果物の上書きや外部への二重書き込みにも注意します。
- 旧方式を導入済みでも、この手順では `spot-retry.py`、`spot-retry.ini` は使いません。**旧監視コマンドと標準方式を同じジョブに併用しません。** Cluster-Init から旧方式を外す場合は、追加した `slurm-spot-retry` の割り当てだけを外し、既存の `slurm:scheduler` は残します。
