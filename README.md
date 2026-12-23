# Azure CycleCloud の Slurm で Spot ジョブを再投入する

Azure CycleCloud で起動した Ubuntu の Slurm クラスタに、通常 VM を使う `htc` とは別に、CPU ワークロード向けの Spot 専用パーテーション `htcspot` を作ります。実行中に Spot Eviction が起きたときは、設定した回数までジョブを再投入します。SMTP リレーなしで導入できます。

パーテーションは Slurm のジョブの投入先です。CycleCloud は、その投入先に対応する VM のグループ（ノード配列）を管理します。`htcspot` はクラスタ起動時に構成されますが、VM 自体は通常、ジョブからの要求に応じて起動します。

## ここで実装する動作

| 状況 | 動作 |
|---|---|
| ジョブが正常終了した | 終了。再投入もメール送信もしない |
| 実行を開始した試行に Azure の `Preempt` 記録があり、Slurm が `NODE_FAIL` を記録した | 残り回数があれば、同じスクリプトを `htcspot` に再投入。新しい Slurm Job ID が付く |
| 初回と再投入 3 回がすべて上記の条件で中断した | 4 回目の中断で終了し、上限到達を実行ログに記録。5 回目は投入しない |
| アプリのエラー、手動キャンセル、あるいは Azure の証跡がないノード障害 | Eviction とみなさず、再投入しない |

このサンプルは **単一クラスタ、単一ノード、CPU ワークロード、ジョブ配列なし**が対象です。ユーザーが自分のジョブを投入、監視する仕組みで、通常の `sbatch` や既存の `htc` には影響しません。Slurm 自体の requeue（同じ Job ID で再開）は使いません。`spot_retry = 3` の `3` は初回を含まない再投入回数です。

## Step 1. 前提を確認する

- **CycleCloud 管理者**：検証用クラスタ、または既存環境と分離した複製を用意します。以下のテンプレート操作は [CycleCloud Slurm プロジェクト 4.x](https://learn.microsoft.com/azure/cyclecloud/slurm-4?view=cyclecloud-8) 向けです。CycleCloud 本体、Slurm プロジェクト、Slurm 本体のバージョンは別々なので記録してください。Slurm 本体は `sinfo --version` で確認できます。
- **Azure 管理者**：`htc` で使っている CPU VM の SKU を確認し、対象リージョンでその SKU の Spot VM を利用できるか、Spot の vCPU クォータに VM 1 台分以上の空きがあるかを確認します。クォータに空きがあっても、実際の Spot 容量は保証されません。
- **Slurm 管理者**：ジョブアカウンティングや会計 DB は不要です。`AccountingStorageType = (null)` のまま使えます。代わりに、Slurm コントローラーが終了ジョブの情報を保持している間に、一般ユーザーが `scontrol` で自分のジョブの終了状態を読めることが前提です。
- **ジョブ投入者**：Spot ではないノードから投入します。この記事では Scheduler ノードに SSH して投入します。Scheduler と計算ノードの両方に `python3`（3.8 以降）と Bash があり、共有ホームなどが**同じ絶対パス**で見えることを確認します。Eviction の証跡は両方のノードから見える共有ファイルシステムに保存します。VM の `/tmp` やローカルディスクは使いません。

## Step 2. テンプレートから `htcspot` を作る

1. CycleCloud CLI を構成済みの管理端末で、**稼働中の環境と同じ Slurm プロジェクトのリリース**からテンプレートを用意します。既存のクラスタがカスタムテンプレートを使っているなら、その原本を使います。元のテンプレートとパラメーターをバックアップし、リポジトリにはパラメーターのエクスポートを含めません。
2. 対象の `[cluster ...]` 内で、既存 `[[nodearray htc]]` と同じ階層に以下を追記します。CycleCloud の編集画面で、通常 VM 用の **HTC Spot** はオフにしたままにします。`htcspot` の設定には影響しません。

   ```ini
   [[nodearray htcspot]]
   Extends = htc
   Interruptible = true
   MaxPrice = -1
   ## MachineType = Standard_F8as_v7
   ## MaxCoreCount = 24

       [[[configuration]]]
       slurm.partition = htcspot
       slurm.default_partition = false
   ```

   `Extends = htc` により、VM サイズ、ノード数の上限（Slurm プロジェクト 4.0.12 の標準テンプレートでは `MaxCount`）、イメージなどを既存の `htc` から引き継ぎます。`Interruptible = true` は [`htcspot` で Spot を使う設定](https://learn.microsoft.com/azure/cyclecloud/how-to/use-spot-instances?view=cyclecloud-8)です。`slurm.default_partition = false` により、`htcspot` は既定の投入先になりません。`MaxPrice = -1` は価格上限による Eviction を避ける設定で、容量都合の Eviction は防げません。
3. 停止済みの**検証対象**のクラスタに反映します。例の `slurm-lab` は実際の検証クラスタ名、`slurm` はテンプレート内の `[cluster ...]` の名称に置き換えます。`--force` は既存定義を更新するので、本番では変更管理に従ってください。

   `-f` に渡す `modified-slurm.txt` は、既存クラスタのテンプレート原本をコピーし、手順 2 の `[[nodearray htcspot]]` を追記した**テンプレート全体**です。ファイル名は例なので、編集済みのファイルが `slurm.txt` なら `-f ./slurm.txt` に置き換えます。一方、`-p` には `cyclecloud export_parameters` で出力した JSON を渡し、既存クラスタのパラメーター値を引き継ぎます。

   ```bash
   umask 077
   cyclecloud export_parameters slurm-lab > slurm-lab-parameters.json
   cyclecloud import_cluster slurm-lab -c slurm -f ./modified-slurm.txt \
     -p ./slurm-lab-parameters.json --force
   cyclecloud start_cluster slurm-lab
   ```

   起動済みクラスタへの適用は公式の[クラスタ変更手順](https://learn.microsoft.com/azure/cyclecloud/slurm-4?view=cyclecloud-8#make-cluster-changes)を参照してください。スケジューラで実行する `azslurm scale` には `slurmctld` の再起動が含まれます。自動生成される `azure.conf` を直接編集しても、次の生成で失われます。
4. Scheduler に SSH 接続し、`htc` と `htcspot` が別に存在することを確認します。

   ```bash
   sinfo -o '%P %a %D %t %G'
   scontrol show partition htc
   scontrol show partition htcspot
   ```

   `htcspot` のノードが未起動でも異常ではありません。VM の優先度が本当に `Spot` かどうかは Step 4 で確認します。

## Step 3. ジョブ監視を準備する

**管理者が再投入回数を決め、一般ユーザーは実行したいジョブだけを指定します。** 監視用のサービスを常駐させる必要はありません。ユーザーが Step 4 のコマンドを実行すると、Scheduler ノードでそのジョブ専用の監視が始まります。

| ファイル | 置き場所 | 役割 |
|---|---|---|
| [spot-retry.py](./spot-retry.py) | Scheduler の `/usr/local/lib/spot-retry/` | 管理者が配布する投入、監視コマンド |
| [spot-retry.ini](./spot-retry.ini) | Scheduler の `/etc/slurm-spot-retry/` | Cluster-Init が管理者の設定を配置するファイル |
| [demo-workload.sh](./demo-workload.sh) | ユーザーの共有ホーム | 計算ノードで実行する検証ジョブ。実運用では自分の Bash スクリプトに置き換える |

### 3-1. 管理者：Scheduler の Cluster-Init で自動配置する

同じ VM を再起動するだけなら、通常 `/etc` の内容は残ります。ただし、CycleCloud の **Terminate → Start** などで Scheduler が新しい OS ディスクから作り直されると、手動で置いたファイルは残らないことがあります。そこで、管理者が原本を Scheduler の外で管理し、[CycleCloud の Cluster-Init](https://learn.microsoft.com/azure/cyclecloud/how-to/projects?view=cyclecloud-8) で起動時に配置します。

管理サーバーでは **既存の Slurm プロジェクト**と、今回追加する**再投入用プロジェクト**を別々に扱います。例えば、次のように異なる場所にあっても問題ありません。

```text
$HOME/
├── cyclecloud_projects/cyclecloud-slurm/   # 既存。Step 2 で使った Slurm プロジェクト
│   ├── project.ini
│   └── templates/
└── slurm-spot-retry/                      # 追加。Cluster-Init のアップロード元
    ├── project.ini
    └── specs/default/cluster-init/
        ├── files/                         # spot-retry.py、spot-retry.ini
        └── scripts/                       # 10-install-spot-retry.sh
```

`spot-retry.py` や初期化スクリプトを、既存の `cyclecloud-slurm/specs/` に入れる必要はありません。Step 2 で `htcspot` を追加済みなら、以下の画面操作で Scheduler に初期化手順を追加でき、テンプレートの再編集は不要です。

1. **管理端末で Cluster-Init プロジェクトを作り、サンプルを配置する。** ここでいう管理端末は CycleCloud CLI を実行するマシンです。SSH で管理サーバーに接続している場合、記事を開いている PC のファイルは、管理サーバーからは見えません。また、`cyclecloud project init` はプロジェクトのひな型を作るだけで、この記事のサンプルは取得しません。

   ```bash
   cd "$HOME"
   cyclecloud project init slurm-spot-retry
   cd "$HOME/slurm-spot-retry"
   mkdir -p specs/default/cluster-init/files
   ```

   プロジェクトがすでにある場合は `project init` をやり直さず、`cd` と `mkdir -p` だけ実行します。`default` は初期化手順の名前です。

   [spot-retry.py](./spot-retry.py) と [spot-retry.ini](./spot-retry.ini) が **PC 側にある場合**は、2 ファイルを保存したディレクトリで、SSH 接続先を実際のユーザー名と管理サーバー名に置き換えて転送します。直接 SSH 接続できない場合は、利用中の承認済みの転送方法で同じ場所に置きます。

   ```bash
   scp ./spot-retry.py ./spot-retry.ini \
     azureuser@management-host:slurm-spot-retry/specs/default/cluster-init/files/
   ```

   **管理端末にすでにある場合**は、`scp` の代わりに、実際の保存先から `cp` します。次の `/path/to/downloads` は例です。コピー元を `../` と決め打ちしないでください。

   ```bash
   cp /path/to/downloads/spot-retry.py /path/to/downloads/spot-retry.ini \
     "$HOME/slurm-spot-retry/specs/default/cluster-init/files/"
   ```

   管理端末で `ls -l "$HOME/slurm-spot-retry/specs/default/cluster-init/files/"` を実行し、2 ファイルがそろったことを確認します。

   管理者は `specs/default/cluster-init/files/spot-retry.ini` を編集します。これが設定の原本です。

   ```ini
   [spot]
   spot_retry = 3
   ```

   `3` は初回を除いた回数です。すべての試行が Eviction で中断した場合は合計4回投入します。`0` なら再投入しません。

2. **ファイルを配置するスクリプトを書く。** プロジェクト内の `specs/default/cluster-init/scripts/10-install-spot-retry.sh` に次を保存します。`CYCLECLOUD_SPEC_PATH` は Cluster-Init 実行時に CycleCloud が渡すディレクトリです。

   ```bash
   #!/usr/bin/env bash
   set -euo pipefail

   source_dir="${CYCLECLOUD_SPEC_PATH:?Run this script from CycleCloud Cluster-Init}/files"
   install -d -o root -g root -m 0755 /usr/local/lib/spot-retry /etc/slurm-spot-retry
   install -o root -g root -m 0644 "$source_dir/spot-retry.py" \
     /usr/local/lib/spot-retry/spot-retry.py
   install -o root -g root -m 0644 "$source_dir/spot-retry.ini" \
     /etc/slurm-spot-retry/spot-retry.ini
   ```

3. **プロジェクトをアップロードする。** 同じプロジェクトディレクトリで、`project.ini` の `version` が `1.0.0` であることを確認します。Locker は CycleCloud が起動時に初期化ファイルを取得するためのストレージです。`cyclecloud locker list` で候補を確認し、`my-locker` を **Scheduler が使用する Locker の名前**に置き換えます。初期化スクリプトは管理者権限で実行されるため、プロジェクトとアップロード先の書き込み権限は管理者に限定してください。

   ```bash
   cd "$HOME/slurm-spot-retry"
   chmod 0755 specs/default/cluster-init/scripts/10-install-spot-retry.sh
   cyclecloud locker list
   cyclecloud project upload my-locker
   ```

4. **CycleCloud の画面で、既存の Scheduler Cluster-Init を残したまま追加する。** クラスタの **Edit → Advanced Settings → Scheduler Cluster-Init** を開きます。`slurm:scheduler:4.0.12` のような既存の項目は Scheduler の構成に使われているので、削除も置き換えもしません。行の右にある **`+`** で入力欄を増やし、**追加した欄の Browse** から、アップロードした `slurm-spot-retry:default:1.0.0` を選びます。既存項目と追加項目の両方が表示されていることを確認して **Save** します。（忘れないように！）別のノードの Cluster-Init 欄や **Cloud-init** タブは変更しません。

   ![CycleCloud の Advanced Settings 画面全体。Scheduler Cluster-Init に既存と追加の2項目が表示されている](./scheduler-cluster-init-full.png)

   新しい項目が見つからない場合は、既存項目を変更せず、アップロードした Locker とプロジェクトの版を確認します。`Scheduler Cluster-Init` の画面設定は、標準テンプレートの `AdditionalClusterInitSpecs = $SchedulerClusterInitSpecs` 経由で Scheduler に渡されます。将来テンプレートを再インポートするときは、古いパラメーター JSON を使い回さず、画面で保存した後の状態を再エクスポートします。

5. **新しく起動した Scheduler で確認する。** 再作成後の自動配置を検証する場合は、ジョブがない専用の検証クラスタで Scheduler を新規プロビジョニングします。既存 VM の再起動だけでは、再作成されたときにファイルが戻ることまでは検証できません。`azureuser` などの一般ユーザーで SSH 接続し、次のコマンドを実行します。`stat` で両方のファイルが `root:root`、権限が `644` になっていること、`grep` で設定値が `spot_retry = 3` であることを確認します。

   ```bash
   stat -c '%U:%G %a %n' \
     /usr/local/lib/spot-retry/spot-retry.py /etc/slurm-spot-retry/spot-retry.ini
   grep '^spot_retry' /etc/slurm-spot-retry/spot-retry.ini
   ```

   ファイルがなければ、まず画面で選んだ版と Locker のアップロード先を照合し、Scheduler の Cluster-Init ログ（`$JETPACK_HOME/logs/cluster-init/slurm-spot-retry/default/`）を確認します。

   **後から回数を変える場合**は、プロジェクト内の原本を更新し、アップロードします。すでに稼働中の Scheduler にすぐ適用したい場合は、管理者が同じ設定を `/etc/slurm-spot-retry/spot-retry.ini` にも反映します。Cluster-Init は既存ノードで毎回再実行されるわけではなく、監視スクリプトも設定を起動時に1回だけ読むため、変更後の値が使われるのは**次に起動した監視**からです。

   **以前の版を配置済みの場合**は、Cluster-Init プロジェクトの `files/spot-retry.py` を `htcspot` 用の最新版に差し替え、新しい版をアップロードして割り当て直します。稼働中の Scheduler ですぐ使う場合は、管理者が `/usr/local/lib/spot-retry/spot-retry.py` も更新します。利用者の共有ホームに置いた検証用ジョブも最新版に差し替えてください。再投入回数を変えないなら、`spot-retry.ini` の上書きは不要です。

### 3-2. 一般ユーザー：共有ホームに実行するジョブを置く

通常のユーザー（例：`azureuser`）で Scheduler に接続します。共有ホーム上に作業用ディレクトリを作り、[demo-workload.sh](./demo-workload.sh) をその中に置きます。ホームが計算ノードと共有されていない環境では、両方のノードから同じ絶対パスで見える領域を使ってください。

```bash
mkdir -p "$HOME/spot-jobs"
cd "$HOME/spot-jobs"
ls -l ./demo-workload.sh
test -r /etc/slurm-spot-retry/spot-retry.ini \
  && test ! -w /etc/slurm-spot-retry/spot-retry.ini \
  && echo 'Retry policy is readable but not writable'
```

ここまでで投入の準備は完了です。一般ユーザーは [spot-retry.ini](./spot-retry.ini) を自分の作業ディレクトリにコピーする必要はありません。Step 4 の起動時に、監視スクリプトが計算ノード側で使うコードを共有の `runs/` 以下へ自動でコピーします。設定ファイルはコピーしないため、計算ノードに管理者用ファイルを個別に配置する必要はありません。

配布したコマンドには回数や設定ファイルを上書きするオプションはありません。ただし、**この上限が適用されるのは配布したコマンドによる自動再投入だけ**です。一般ユーザーが直接 `sbatch` したり、自前のスクリプトで再投入したりすることまで禁止するには、投入経路や再投入の制御を管理者側に集約する別の設計が必要です。

通常は SMTP なしで実行します。Scheduler に送信可能な `/usr/sbin/sendmail` 互換のメール転送エージェントが**すでにある場合だけ**、`--email <宛先>` を追加すると再投入の上限到達時にもメールを送れます。

### 再投入の仕組み

Slurm にジョブを登録するコマンドは、通常どおり **`sbatch`** です。`python3` は Slurm の代わりではなく、このサンプルの監視スクリプトを起動するために使います。監視スクリプトが `sbatch` を呼び出して初回の投入を行い、終了状態を監視し、条件を満たしたときだけ再び `sbatch` を呼び出します。

1. Scheduler 上の監視プロセスが `--partition=htcspot --no-requeue` 付きで投入します。[`scontrol -o show job`](https://slurm.schedmd.com/scontrol.html) で約 5 秒ごとに `JobState` と `ExitCode` を確認し、終了が確認できるまで次の試行は投入しません。管理者設定や別の自動化で requeue していないことは、`Requeue=0` と複数試行の Job ID で確認します。
2. 計算ノードではワークロードを実行しながら、Azure の [Scheduled Events](https://learn.microsoft.com/azure/virtual-machines/linux/scheduled-events) を約 2 秒間隔で読みます。同じグループの別 VM 向けのイベントも届くため、`Resources` に自 VM の IMDS `compute.name` が含まれる `Preempt` だけを記録します。`preempt.json` は試行ごとの共有ディレクトリに保存します。CycleCloud 自身もイベントを読むため、このサンプルは **GET のみ**で、イベントを承認しません。
3. 監視側は同じ Job ID の `preempt.json` と Slurm の `NODE_FAIL` の両方がある場合だけ再投入します。Slurm の `PREEMPTED` は Azure の `Preempt` とは別で、Slurm のスケジューリングポリシーでも起こり得ます。正常終了は、直前に `Preempt` が記録されていても成功です。Spot 容量が取れず `PENDING` が続く場合、このサンプルは待機を継続します。不要になった場合は投入者が該当の Job ID をキャンセルします。

**終了状態を確認できる期間に注意してください。** `scontrol` が読むのは永続的な履歴ではなく、コントローラーが保持しているジョブ情報です。[`MinJobAge`](https://slurm.schedmd.com/slurm.conf.html#OPT_MinJobAge) は、終了したジョブの情報が削除対象になるまでの最短時間で、Slurm の既定値は 300 秒です。実際の設定は次のコマンドで確認できます。

```bash
scontrol show config | grep -Ei 'AccountingStorageType|MinJobAge'
```

監視は対象ジョブの終了まで動かしておきます。レコードが消えた場合や、コントローラーに問い合わせできない場合は、状態不明を Eviction とみなさず、エラーを出して再投入せずに停止します。再実行する前に `squeue` で元のジョブがまだ実行中でないか確認してください。

**Azure 側の制約**：`Preempt` はベストエフォートです。通知が届かない、VM 停止までに共有ストレージへ書けない、Slurm が `NODE_FAIL` 以外を記録する、といった場合は自動再投入しません。CycleCloud のイベントログ、`preempt.json`、監視ログを突き合わせてください。Eviction の見逃しを許容できないなら、VM の外で [CycleCloud の Event Grid イベント](https://learn.microsoft.com/azure/cyclecloud/how-to/event-grid)を永続化し、VM と Slurm ジョブの割り当てを照合する仕組みを別途設計します。

## Step 4. 一般ユーザー：ジョブを投入して結果を見る

まずは Eviction を起こさずに、検証ジョブが最後まで動くことを確認します。管理者が Step 3-1 の準備を終えていれば、ユーザーが用意するのは Step 3-2 で共有ホームに置いた [demo-workload.sh](./demo-workload.sh) だけです。

### 4-1. 端末 A：ジョブを投入する

`azureuser` などの一般ユーザーで Scheduler に SSH 接続し、以下を `sudo` なしで実行します。**自動再投入を使う場合、手動で `sbatch` は実行しません。** 下のコマンドが最初のジョブを投入し、そのまま監視します。

```bash
cd "$HOME/spot-jobs"
umask 077
python3 -I -u /usr/local/lib/spot-retry/spot-retry.py \
  --work-root "$PWD/runs" ./demo-workload.sh
```

`job=123 retry=0/3` と表示されたら、Job ID は `123` です。`0/3` は「初回の投入で、再投入はまだ0回」という意味です。`Run directory:` の行には、ジョブログが置かれるディレクトリが表示されます。**端末 A はジョブが終わるまで閉じず、`Ctrl+C` も押さないでください。** SSH 切断に備えるなら、投入前に `tmux new -s spot-test` でセッションを作り、その中で実行します。

### 4-2. 端末 B：ジョブの状態を確認する

端末 A を開いたまま、別の端末から Scheduler に SSH 接続します。`123` を端末 A に表示された Job ID に置き換えます。

```bash
JOB_ID=123
squeue -j "$JOB_ID" -o '%.18i %.12P %.14T %R'
scontrol -o show job "$JOB_ID"
```

`PENDING` ならまだ実行待ち、`RUNNING` なら実行中です。`scontrol` で `Partition=htcspot`、`Requeue=0`、割り当て先のノード名を確認します。検証時はそのノードを CycleCloud のノード一覧で照合し、Azure 側で VM サイズが `htc` から継承した SKU、優先度が `Spot` であることも確認します。

### 4-3. 結果とログを見る

端末 A の `Run directory:` に表示されたディレクトリの下に、`attempt-0/slurm-123.out` が作られます。検証ジョブは実行開始時に `Ready for the eviction test` を出力し、そこから約10分で終了します。端末 A に `state=COMPLETED exit=0:0 outcome=success` と出れば成功です。

Eviction が起きて再投入の条件を満たすと、**操作しなくても**端末 A に `job=124 retry=1/3` のように**新しい Job ID** が表示されます。状態確認には新しい ID を使い、2回目のジョブログは `attempt-1/` を見ます。再投入の検証は Step 5 で行います。

自分のジョブを実行するときは、共有ディレクトリに Bash スクリプトを置き、投入コマンドの最後の `./demo-workload.sh` をそのファイル名に置き換えます。このサンプルはそのファイルを Bash で実行するため、中に書いた `#SBATCH` 行は投入設定としては使われません。従来どおり手動で `sbatch` を使うこともできますが、その場合はこのサンプルの自動再投入は付きません。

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

   API の成功だけでは Slurm の終了や再投入は確認できません。次の手順で別々に確認します。
3. CycleCloud のイベントログ、`attempt-0/preempt.json` の `job`、`vm`、`event.EventId`、監視ログの `state=NODE_FAIL` を確認します。終了直後なら `scontrol -o show job "$JOB_ID"` でも `JobState=NODE_FAIL` を確認できます。その後、ログに `retry=1/3` と**異なる Job ID**が出れば初回の再投入は成功です。次の Eviction 操作前に、その Job ID の割り当て先を改めて確認します。
4. 再投入後の試行をそのまま完走させ、`outcome=success` を確認します。上限を検証する場合は新たに投入し、初回と再投入 3 回のすべてについて、VM 上で `Ready for the eviction test` を確認した直後に上記操作を繰り返します。期待値は **異なる Job ID が合計 4 個**、`attempt-0` から `attempt-3` まで、`attempt-4` はなし、最後の実行ログに `outcome=retries-exhausted` と `retries_used=3` が出ることです。再投入先で `PENDING` が続く場合は検証未完了です。
5. Eviction 以外の終了で再投入しないことも確認します。Eviction せずに `exit 1` で終わるワークロードを投入し、`FAILED`、`outcome=other-failure`、再投入なしを確認します。

GitHub にあるサンプルのロジックだけを、Azure や Slurm がない環境で確認する場合は `python3 -B -m unittest -v test_spot_retry.py` を実行します。これは模擬入力の検証です。上記の VM 停止と `scontrol` から取得できる終了状態は実機で別途確認してください。

## 運用に入れる前に

- 再投入はバッチの**先頭から**実行します。長時間の処理は共有ストレージにチェックポイントを保存し、次の試行で読み込ませます。途中まで書いた成果物の上書きや外部サービスへの二重書き込みを避ける設計が必要です。
- 監視を中断しても投入済みジョブは残り得ます。`squeue -u "$USER" -p htcspot` と実行ディレクトリを確認してから、必要な Job ID だけをキャンセルします。サンプルは監視プロセスの異常終了から自動復元しません。安易に自動起動すると二重投入になり得るため、常時運用にはジョブ管理状態と通知を永続化する仕組みを用意してください。
- 検証後は保留中、実行中のジョブを確認し、専用の検証クラスタは不要になった時点で停止または廃止します。計算 VM のほか、スケジューラや共有ストレージも課金対象になり得ます。検証ログを公開するときは、メールアドレス、サブスクリプション ID、リソース名、内部ホスト名を除いてください。
