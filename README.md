# Azure CycleCloud の Slurm クラスタで再実行を有効にする

通常の CPU VM を使う `htc` とは別に、Spot VM 専用の `htcspot` パーテーションを作ります。利用者は、いつもの `sbatch` に投入先と `--requeue` を指定します。

```bash
sbatch --partition=htcspot --requeue ./demo-workload.sh
```

Slurm が実行中の VM の Eviction をノード障害として処理すると、ジョブは**同じ Job ID のまま**キューに戻ります。次のノードが確保されると、バッチスクリプトは**先頭から**実行されます。再実行回数を抑える場合は、管理者が Step 5 の監視を Scheduler に設定します。

> **標準機能の範囲**：[`--requeue`](https://slurm.schedmd.com/sbatch.html#OPT_requeue) は Azure の Eviction 記録を照合していません。この場合、Spot Eviction 以外のノード障害や Slurm のプリエンプションでも、構成によっては再実行されます。[`MaxBatchRequeue`](https://slurm.schedmd.com/slurm.conf.html#OPT_MaxBatchRequeue) はクラスタ全体の設定で、`htcspot` の Eviction を「最大3回」に制限する設定ではない点、ご理解下さい。

## Step 1. 前提を確認する

- **クラスタ管理者**：対象の Slurm クラスタを展開します。以下は [CycleCloud Slurm プロジェクト 4.x](https://learn.microsoft.com/azure/cyclecloud/slurm-4?view=cyclecloud-8) の構成例です。
- **Azure 管理者**：`htc` が使う CPU VM の SKU を確認します。同じ SKU を対象リージョンで Spot として使えること、Spot の vCPU クォータに VM 1 台分以上の空きがあることを確認します。クォータに空きがあっても、実際の Spot 容量は保証されません。
- **ジョブ投入者**：Scheduler ノードに通常ユーザーで接続できること、作業ディレクトリが計算ノードからも同じパスで見えることを確認します。ログや成果物は VM のローカルディスクではなく、共有領域に保存します。

## Step 2. テンプレートから `htcspot` を作る

再実行回数の監視も使う場合は、**クラスタを起動する前に Step 5.1 と Step 5.2 の手順 1** を行い、テンプレートまたは CycleCloud の GUI で監視を割り当ててください。`htcspot` を作成済みの場合、手順 2 の追加は不要です。監視を追加しない場合は、手順 4 の確認から進めます。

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

   `Extends = htc` で VM サイズ、イメージ、ノード数の上限を継承します。`Interruptible = true` は [`htcspot` を Spot にする設定](https://learn.microsoft.com/azure/cyclecloud/how-to/use-spot-instances?view=cyclecloud-8)です。通常 VM 用の `htc` を維持するなら、CycleCloud の編集画面で **HTC Spot** はオフのままにします。

3. 編集したテンプレートで**Slurm クラスタ**を展開します。`slurm-lab` はクラスタ名、`-c Slurm` はテンプレートの `[cluster ...]` 内の名前です。`-f` には**編集済みテンプレート全体**、`-p` には環境に合ったクラスタパラメーターの JSON を指定します。新規作成や削除後の再展開に `--force` は不要です。

   ```bash
   cyclecloud import_cluster slurm-lab -c Slurm -f ./modified-slurm.txt \
     -p ./slurm-lab-parameters.json
   ```

   GUI で監視を割り当てる場合は、この時点で Step 5.2 の手順 1「方法 B」を行います。割り当てを保存してからクラスタを起動します。

   ```bash
   cyclecloud start_cluster slurm-lab
   ```

   ![CycleCloud でクラスタが起動し、Scheduler が Ready になった状態](./cluster_running.jpg)

   既存クラスタの設定を再利用する場合は、削除や置き換えの**前に** `umask 077` を設定して `cyclecloud export_parameters slurm-lab > slurm-lab-parameters.json` を実行します。停止済みの検証クラスタを同名で置き換える場合に限り、影響を確認したうえで `import_cluster` に `--force` を付けます。

   稼働中のクラスタへの反映は [CycleCloud の公式手順](https://learn.microsoft.com/azure/cyclecloud/slurm-4?view=cyclecloud-8#make-cluster-changes)を参照してください。`azslurm scale` は `slurmctld` を再起動するため、稼働中のジョブへの影響を確認します。

4. Scheduler で `htc` と `htcspot` が別々に表示されることを確認します。`idle~` は、VM がまだ起動していないノード枠です。

   ```bash
   sinfo
   scontrol show partition htcspot
   ```

   `htcspot` が表示されない場合は、管理者が `azslurm partitions` で生成結果を確認します。`no capacity` が出る場合は、Spot vCPU クォータ、ノード配列の上限、対象 SKU の設定を確認します。

   ![Scheduler で htc と htcspot のパーテーションを確認した結果](./cluster_queue_status.jpg)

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

   `Partition=htcspot`、`Requeue=1` を確認します。`PENDING` は実行待ち、`RUNNING` は実行中を意味します。`--requeue` を明示しているので、この検証のためにクラスタ全体の [`JobRequeue`](https://slurm.schedmd.com/slurm.conf.html#OPT_JobRequeue) を変更する必要はありません。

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

`htcspot` の通常のバッチジョブを定期的に確認します。`Restarts` が設定値に達したら、Slurm の [`scontrol update ... Requeue=0`](https://slurm.schedmd.com/scontrol.html#OPT_Requeue) で、そのジョブの次回以降の自動 requeue を無効にします。例えば、設定値が `3` なら、初回は数えず、**3回目の再実行は止めません**。`htc` やクラスタ全体の `JobRequeue` は変更しません。この例は Ubuntu の単一 Scheduler 構成を対象とし、ジョブ配列、異種ジョブ、複数のパーテーションを指定したジョブは対象外です。

> **厳密な上限ではありません。** 監視で設定を変更する前に再度 Eviction されると、4回目の requeue が先に起きることがあります。監視はすでにキューに戻ったジョブを取り消しません。また、`Restarts` には Eviction 以外の再実行も含まれます。この方式は、Azure の Eviction だけを数えたり、4回目のキュー戻しを確実に防いだりするものではありません。

### 5.1 管理端末：Cluster-Init プロジェクトを Locker に登録する

1. CycleCloud CLI を使える管理端末に、このリポジトリの [Cluster-Init プロジェクト](./cluster-init/htcspot-requeue-limit) をディレクトリごと用意します。Scheduler にファイルを手作業でコピーする必要はありません。
2. プロジェクト内の [requeue-limit.conf](./cluster-init/htcspot-requeue-limit/specs/default/cluster-init/files/requeue-limit.conf) に、上限を**数字だけで1行**指定します。初期値は `3`、指定範囲は `1` から `99999` です。標準以外の場所に Slurm コマンドをインストールする構成では、同梱の [systemd サービス](./cluster-init/htcspot-requeue-limit/specs/default/cluster-init/files/htcspot-requeue-limit.service) の `PATH` に、`squeue` と `scontrol` があるディレクトリを追加します。
3. リポジトリのルートから次を実行します。`my-locker` は `cyclecloud locker list` に表示される、**対象クラスタの Scheduler が使用する Locker の名前**に置き換えます。

   ```bash
   cyclecloud locker list
   (cd cluster-init/htcspot-requeue-limit && cyclecloud project upload my-locker)
   ```

   アップロード先と Scheduler の Locker が異なる場合は、方法 A の `[[[cluster-init ...]]]` の直下に `SourceLocker = my-locker` を指定できます。方法 B の GUI 手順では、対象クラスタの Scheduler が使用する Locker にアップロードしておきます。詳細は [CycleCloud のプロジェクトと Locker の説明](https://learn.microsoft.com/azure/cyclecloud/how-to/projects?view=cyclecloud-8#lockers)を参照してください。

### 5.2 管理端末：Scheduler に Cluster-Init を割り当てる

1. クラスタの起動前に、次の**どちらか一方**で割り当てます。いずれも Scheduler が対象です。標準の `slurm:scheduler` は**置き換えず**、`HTC Cluster-Init` や `htcspot` のノード配列にも追加しません。

   **方法 A：テンプレートで指定する**

   Step 2 の `modified-slurm.txt` を開き、既存の `[[node scheduler]]` 節に、標準の定義とは別に次の1行を追加します。

   ```ini
       [[[cluster-init htcspot-requeue-limit:default:1.0.0]]]
   ```

   末尾の `1.0.0` は、アップロードした [project.ini](./cluster-init/htcspot-requeue-limit/project.ini) の `version` です。Step 2 の手順 3 で、編集済みテンプレートをインポートしてクラスタを起動します。

   **方法 B：CycleCloud の GUI で `+` から追加する**

   1. CycleCloud の **Clusters** で対象クラスタを開き、起動前に **Edit** を選びます。クラスタの新規作成画面で設定する場合も同じ項目を使います。
   2. **Advanced Settings** を開き、**Scheduler Cluster-Init** の横にある **`+`** をクリックして新しい行を追加します。
   3. 追加した行で **Project** に `htcspot-requeue-limit`、**Spec** に `default`、**Version** に `1.0.0` を選びます。既存の `slurm:scheduler` の行が表示されていれば、その行は変更せずに残します。監視用プロジェクトが一覧に出ない場合は、Step 5.1 の Locker とアップロードしたバージョンを確認します。
   4. **Save** で保存し、クラスタを起動します。監視用の1行を `modified-slurm.txt` に追加する必要はありません。

   ![CycleCloud の Advanced Settings にある Scheduler Cluster-Init の画面例](./scheduler-cluster-init-full.png)

   どちらの方法でも、起動時に [00-install.sh](./cluster-init/htcspot-requeue-limit/specs/default/cluster-init/scripts/00-install.sh) が Scheduler へ設定ファイル、監視スクリプト、systemd ユニットを配置し、タイマーを有効化します。監視サービスは `slurmctld` が起動するまで処理を行いません。
2. CycleCloud で Scheduler の構築が完了したら、Scheduler に接続し、**手動でインストールや有効化をする前に**次のコマンドで自動配置を確認します。

   ```bash
   cat /etc/htcspot-requeue-limit
   systemctl is-enabled htcspot-requeue-limit.timer
   systemctl is-active htcspot-requeue-limit.timer
   systemctl list-timers htcspot-requeue-limit.timer
   sudo -A journalctl -u htcspot-requeue-limit.service -n 20 --no-pager
   ```

   初期値のままなら `3`、タイマーの状態は `enabled`、`active` と表示されます。監視サービスは処理の合間には停止状態で正常です。設定ファイルがない場合やタイマーが見つからない場合は、Scheduler の Cluster-Init の割り当て、Locker のアップロード先、バージョン、Scheduler の `$JETPACK_HOME/logs/cluster-init/htcspot-requeue-limit/default` を確認します。
3. 削除後の再展開でも、Locker にプロジェクトを残しておきます。方法 A では、**同じ編集済みテンプレートとクラスタパラメーターを再利用**します。方法 B で追加した項目はテンプレートには書き込まれないため、削除前に GUI で保存済みのクラスタパラメーターを Step 2 の手順 3 に沿ってエクスポートし、再展開時に再利用します。保存済みパラメーターを使わない場合は、起動前に GUI で追加し直します。新しい Scheduler で手順 2 の確認を繰り返します。

### 5.3 上限の動作を検証する

1. 検証クラスタに Step 3 のコマンドで新しいジョブを投入します。`JobRequeue=1` のクラスタでは、利用者は `sbatch --partition=htcspot ./demo-workload.sh` でも投入できます。検証では、再実行のたびにログを残すため、Step 3 の `--open-mode=append` 付きのコマンドを使います。
2. VM を停止せずに監視を検証するには、Scheduler の管理者が、検証ジョブが `RUNNING` であることを確認してから、次の操作を**1回ずつ**行います。`JOB_ID` には今回の検証ジョブの ID を設定します。`scontrol requeue` は対象ジョブの現在の実行を中断します。

   ```bash
   sudo -A scontrol requeue "$JOB_ID"
   scontrol -o show job "$JOB_ID"
   ```

   同じ Job ID が再び `RUNNING` になってから次の操作を行います。上限が `3` なら、`Restarts=1` と `Restarts=2` では `Requeue=1` のままです。`Restarts=3` では次の監視実行を待ち、`Requeue=0` に変わることを確認します。サービスのログには `Disabled requeue for job ...` が出ます。
3. **`Restarts=3`、`Requeue=0`、`RUNNING` を確認した後**、Step 4 の方法で、現在割り当てられている検証用 Spot VM に模擬 Eviction を行います。Slurm が障害を検知した後、同じ Job ID が `NODE_FAIL` で終了し、`Restarts=4` にならないことを確認します。アカウンティングなしの環境では、終了レコードが消える前に `scontrol` で確認してください。上限到達後の確認に `scontrol requeue` を使うと、管理者による手動操作の検証になり、自動 requeue が止まったことは確認できません。

稼働中の Scheduler だけで上限を変更する場合は `/etc/htcspot-requeue-limit` を編集します。次回の監視で読み直すため、サービスの再起動は不要です。ただし、すでに `Requeue=0` にしたジョブは自動で `1` に戻りません。**次の再展開にも設定を引き継ぐ**場合は、プロジェクト内の `requeue-limit.conf` を変更し、`project.ini` のバージョンを上げて Locker にアップロードし直し、テンプレートまたは GUI で監視用 Cluster-Init のバージョンも合わせます。稼働中の監視を停止するには `sudo -A systemctl disable --now htcspot-requeue-limit.timer` を実行します。次の再展開でも監視を外す場合は、テンプレートまたは GUI から監視用の行だけを削除します。

## 運用に入れる前に

- 再実行は処理の途中から再開するわけではありません。長時間ジョブは共有ストレージにチェックポイントを書き、再起動時に読み込めるようにします。成果物の上書きや外部への二重書き込みにも注意します。
