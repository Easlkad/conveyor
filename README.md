# conveyor

Postgres üzerinde Go background job kuyruğu ve workflow motoru:
tip güvenli worker kaydı, transactional enqueue, bağımsız kuyruklar, öncelik,
concurrency, retry/discard, graceful shutdown, lease/heartbeat/rescuer,
zamanlama, unique jobs, iptal, LISTEN/NOTIFY, kalıcı cron ve DAG/saga workflow;
Prometheus metrikleri, gömülü dashboard ve CLI. Jobradar gibi periyodik veri
toplama ve GoJobist gibi transactional bildirim işleri için tasarlandı.

Bu bir portfolyo kütüphanesidir. Gerçek Postgres testleri, tekrarlanabilir process
çökme testi ve donanım/metotla birlikte benchmark kayıtları sunar. Teslim garantisi
at-least-once; dış servis yan etkilerinde exactly-once garantisi vermez.

## Hızlı başlangıç (Windows + WSL Ubuntu)

Go 1.27.2 toolchain otomatik indirilir (`GOTOOLCHAIN=auto`). Windows'ta race testi
için PATH üzerinde GCC ve `CGO_ENABLED=1` gerekir. Docker WSL Ubuntu içinde:

```powershell
wsl -d Ubuntu -- bash -lc 'cd /mnt/d/Personal/conveyor && docker compose up -d --wait'
$env:DATABASE_URL = 'postgres://conveyor:conveyor@127.0.0.1:55432/conveyor?sslmode=disable'
go run ./examples/basic
go run ./examples/order
```

Bu makinedeki GCC 6.3 yalnız 32-bit derlediğinden Windows race derlemesi başarısız
olur. GCC kurulumunu değiştirmeden, 64-bit GCC içeren Go Docker image'ı ile
**vet + gerçek Postgres race testleri + örnek** tek komutta çalıştırılabilir:

```powershell
wsl -d Ubuntu -- bash /mnt/d/Personal/conveyor/scripts/verify.sh
```

Bu komut Postgres'i başlatır, Go 1.27.2 container'ını geçici olarak çalıştırır,
test sonuçlarını, üç örneğin ve CLI'ın doğrulamasını terminale yazar. Go dependency/build cache'leri conveyor'a ait
Docker volume'larında tutulur. Yalnız WSL Linux Docker için host network kullanır.

Örnek üç işi aynı transaction ile ekler: biri ilk denemede tamamlanır, biri
başarısız olup ikinci denemede tamamlanır, biri üç denemeden sonra `discarded`
olur. E-posta gönderimi simülasyondur. Örnek kendi eklediği işleri bekler.
Compose yalnız bu proje için Postgres 18 ve kalıcı bir volume oluşturur.
55432 portu Windows/WSL listener'ları ve durmuş container eşlemeleri kontrol
edilerek seçildi. Port dolarsa WSL'de `CONVEYOR_POSTGRES_PORT` değerini değiştirin
ve DATABASE_URL portunu eşleştirin. Parola yalnız yerel geliştirme içindir.

## Public API

```go
type EmailArgs struct { To string `json:"to"` }
func (EmailArgs) Kind() string { return "email" }

var workers conveyor.Workers
err := conveyor.Register(&workers, func(ctx context.Context, j *conveyor.TypedJob[EmailArgs]) error {
    return sendEmail(ctx, j.Args.To) // idempotent olması gerekir
})
// Her err kontrol edilmelidir; tam çalışan örnek examples/basic içindedir.
client, err := conveyor.NewClient(pool, &workers, conveyor.Config{
    Queues: map[string]int{"emails":4},
})
err = conveyor.Migrate(ctx, pool)
job, err := client.Enqueue(ctx, EmailArgs{To:"alice@example.com"}, conveyor.EnqueueOptions{
    Queue:"emails", MaxAttempts:5, Priority:0,
})
err = client.Run(ctx) // ctx iptal edilince yeni iş alımı durur ve çalışanlar beklenir
```

`Kind()` sabit ve boş olmayan bir isim döndürmeli; argümanlar JSON olarak saklanır.
Worker'ları `NewClient` öncesinde kaydedin; client registry ve queue ayarlarının
kopyasını alır. Generic metotlar Go'da desteklenmediği için kayıt bir package
fonksiyonudur. Enqueue, Args arayüzü kabul eder; handler argümanları generic ve
tip güvenlidir. Enqueue için worker kaydı gerekmez: producer ayrı process olabilir.
Worker yalnız kayıtlı kind'ları işler; bilinmeyen kind'lar kuyrukta bekler.
Kayıtlı kind'ın bozuk JSON payload'ı hata/retry olarak işlenir.

### Transactional enqueue

```go
tx, err := pool.Begin(ctx)
if err != nil { return err }
defer tx.Rollback(context.Background())
_, err = tx.Exec(ctx, "INSERT INTO orders(id) VALUES ($1)", orderID)
if err != nil { return err }
_, err = client.EnqueueTx(ctx, tx, EmailArgs{To:email}, conveyor.EnqueueOptions{Queue:"emails"})
if err != nil { return err }
return tx.Commit(ctx)
```

Sipariş ve iş birlikte commit edilir veya ikisi de rollback olur. `EnqueueTx`
transaction'ı kapatmaz; caller yönetir. sqlc'nin aynı `pgx.Tx` ile çalıştırdığı
sorgularla birlikte kullanılabilir. Transaction conveyor tablolarını görebilmeli.
Pool'u caller açar/kapatır; `Migrate` aynı schema'da migration tablosu ve
transaction advisory lock ile eşzamanlı çağrıları güvenli hale getirir.

## İşleme ve garantiler

```mermaid
flowchart LR
    App -->|Enqueue / EnqueueTx| PG[(Postgres)]
    Cron[Kalıcı cron; advisory lock lideri] -->|occurrence + cursor transaction| PG
    PG -->|SKIP LOCKED; atomik claim| Workers[Queue worker goroutine'leri]
    Workers --> Handler[Typed handler]
    Handler -->|sonuç + hata kaydı transaction'ı| PG
    Workers -->|lease heartbeat| PG
    PG -->|NOTIFY + polling fallback| Workers
    Maintenance[Rescuer + DAG/saga reconciliation] -->|expired lease / sonraki adım| PG
    Admin[CLI + html/template dashboard] -->|güvenli admin geçişleri| PG
    Workers --> Metrics[Process sayaçları ve histogram]
    PG -->|schema geneli durum sayımı| Metrics
    Metrics --> Prometheus[Prometheus scrape]
```

İş alma tek statement içinde `SELECT FOR UPDATE SKIP LOCKED` ve `UPDATE ...
RETURNING` kullanır. Handler boyunca DB transaction/kilit açık tutulmaz. Düşük
`Priority` önce, eşitlikte `run_at`, sonra ID sırası kullanılır. Paralel worker'lar
arasında tamamlanma sırası garanti edilmez. Her queue'nun concurrency limiti
**client başınadır**; iki instance'ın limitleri toplanır. Varsayılan queue
`default`, concurrency 1, polling 250 ms, max_attempts 25'tir.

Retry exponential backoff ve equal jitter kullanır: ilk hata 0.5–1 saniye,
sonraki hata 1–2 saniye, en fazla 1 saat. Süreler Config ile ayarlanabilir.
Başarısız her deneme `conveyor_job_errors` tablosunda zaman ve hata mesajıyla
saklanır; worker panikleri de hata sayılır. Attempt, claim sırasında artar;
limitte iş discarded olur. Handler hatayı `conveyor.Permanent(err)` ile sararsa
(ör. reddedilen bir ödeme: tekrar denemek sonucu değiştirmez) iş deneme hakkı
beklenmeden discarded olur ve bağlı olduğu workflow telafiye geçer. Sonuç kaydı
başarısız olursa Run hata döndürür ve yeni iş almayı durdurur; ilgili iş running kalabilir.

Teslim modeli **at-least-once** olarak tasarlanmıştır; exactly-once yan etki
garantisi yoktur. Dış servise istek başarılı olup tamamlanma kaydı yazılamadan
process çökerse yeniden çalıştırma yan etkiyi tekrarlayabilir. Handler'larda
idempotency anahtarı veya aynı Postgres transaction'ında korunan bir yan etki
kaydı kullanın. Transactional enqueue, dış servis yan etkisine exactly-once
garantisi vermez.

Claim sırasında iş varsayılan 30 saniyelik lease alır; heartbeat her 10 saniyede
yeniler. Rescuer her saniye süresi dolan running işleri retryable yapar; deneme
limiti dolmuşsa discarded yapar. Lease kaybı hata geçmişine yazılır. Süreler
`LeaseDuration`, `HeartbeatInterval`, `RescueInterval` ile ayarlanır; heartbeat
lease süresinden kısa olmalıdır. At-least-once modelinde crash sonrası yeniden
çalıştırma mümkündür; deneme limiti, kalıcı hatalar ve kullanıcı iptali nedeniyle
her işin başarıyla tamamlanması garanti edilmez.

Heartbeat ve sonuç yazımı hem attempt numarasını hem lease geçerliliğini kontrol
eder. Süresi dolmuş lease yenilenemez; eski worker yeni denemenin durumunu
değiştiremez. Heartbeat DB hatasında handler context'i iptal edilir ve iş lease
dolunca kurtarılır. Context'i dinlemeyen handler lease kaybından sonra yan etki
üretebilir; bu kontroller yalnız kuyruk verisini korur. Idempotent handler şarttır.

Her çalışan client LISTEN için pool dışında bir bağlantı açar. Bildirimler
transaction commit'inden sonra gelir; rollback uyandırmaz. Listener koparsa
yeniden bağlanır ve kuyruğu kontrol ettirir. Kaçırılan bildirimler polling ile
telafi edilir. Kanal yalnız uyandırma içindir; argümanlar bildirimlere konmaz.

Kapanışta fetch context iptal edilir; handler context normal drain sırasında
iptal edilmez. ShutdownTimeout (varsayılan 30 sn) sonunda handler context'leri
iptal edilir ve Run `context.DeadlineExceeded` döndürür. İptale uyan handler'ın
hatası retry/discard olarak kaydedilir. Context'i dinlemeyen handler Go'da zorla
durdurulamaz; timeout sonrası heartbeat durur ve lease dolunca başka bir
instance işi kurtarabilir. Normal drain boyunca heartbeat devam eder. Bitmeyen
handler varken pool'u kapatmak sonuç yazımını engeller. Aynı client eski handler
dönene kadar yeniden başlatılamaz.

### Zamanlama, unique jobs ve iptal

```go
job, err := client.Enqueue(ctx, EmailArgs{To:"alice@example.com"}, conveyor.EnqueueOptions{
    Queue:"emails",
    RunAt:time.Now().Add(time.Hour),
    UniqueKey:"order:42:confirmation",
})
job, err = client.Cancel(ctx, job.ID)
```

Gelecekteki RunAt scheduled durumuyla kaydedilir; bakım döngüsü zamanı gelince
available yapar. RunAt sıfır veya geçmişteyse iş hemen available olur. Zamanlama
DB saatine göre değerlendirilir; çalışmaya başlama tam zamanında garanti edilmez.

UniqueKey, **kind + queue + anahtar** kapsamında Postgres unique constraint ile
korunur. Eşzamanlı enqueue mevcut işi döndürür; ilk işin argümanları, zamanı ve
seçenekleri korunur. Anahtar terminal durumlarda da tutulur; job satırı silinirse
yeniden kullanılabilir. Boş anahtar deduplication yapmaz. Aktif işler için partial
index yerine kalıcı anahtar seçildi: sipariş e-postasını tamamlandıktan sonra
yeniden enqueue etmek de aynı işi döndürmelidir. Periyodik işler anahtarına dönem
bilgisini eklemelidir. Unique enqueue dış servis yan etkisine exactly-once sağlamaz.

Cancel pending veya running işi cancelled yapar; completed/discarded/cancelled
işler durumunu korur. Çalışan handler iptali sonraki heartbeat
kontrolünde görür (varsayılan 10 sn); DB sorunu da context'i iptal eder. Cancel
sonrası handler sonucu cancelled durumunu değiştiremez. İptal edilmiş bir işin
daha önce ürettiği yan etki geri alınmaz. Olmayan ID için pgx.ErrNoRows döner.

Aşama 1'den yükseltirken `Migrate` çağrısını tekrarlayın. Yeni migration mevcut
running işlere dolmuş lease verir. Migration öncesinde eski worker sürümünü
durdurun; eski worker lease kurallarını bilmediğinden karma sürüm çalıştırmayın.

## Durumlar

```mermaid
stateDiagram-v2
    [*] --> available: enqueue
    [*] --> scheduled: gelecekteki run_at
    scheduled --> available: zamanı geldi
    available --> running: claim / attempt++
    retryable --> running: run_at geldi / attempt++
    running --> completed: başarı
    running --> retryable: hata / attempt < max_attempts
    running --> discarded: hata / limit ya da Permanent
    running --> retryable: lease doldu / deneme hakkı var
    running --> discarded: lease doldu / limit
    scheduled --> cancelled: Cancel
    available --> cancelled: Cancel
    retryable --> cancelled: Cancel
    running --> cancelled: Cancel / handler context iptali
    scheduled --> discarded: Discard
    available --> discarded: Discard
    retryable --> discarded: Discard
    running --> discarded: Discard / lease kaldırılır
    retryable --> available: manuel Retry; standalone
    cancelled --> available: manuel Retry; standalone
    discarded --> available: manuel Retry; standalone
```

Normal worker akışında terminal durumlar completed, cancelled ve discarded'dır.
Admin Retry standalone cancelled/discarded işleri yeniden açabilir; workflow
işleri ve completed işler yeniden açılmaz. Deneme geçmişi korunur.

## Cron ve lider seçimi

```go
err := client.UpsertPeriodic(ctx, conveyor.PeriodicJob{
    Name:"collect-jobs",
    Spec:"*/15 * * * *",
    Args:CollectArgs{Source:"example"},
    Options:conveyor.EnqueueOptions{Queue:"collect", MaxAttempts:5},
})
// Tanımı silmek gelecekteki işleri durdurur; mevcut işler korunur.
err = client.RemovePeriodic(ctx, "collect-jobs")
```

Tanımlar Postgres'te tutulur; local config listelerini instance'lar arasında
eşitlemek gerekmez. `Run` cron zamanlayıcısını da başlatır. Her client scheduler
için pool dışında bir ek bağlantı kullanır (LISTEN ile toplam iki ek bağlantı).
Schema başına yalnız bir bağlantı session advisory lock tutar; liderin scheduling
transaction'ları aynı bağlantıda çalışır. Bağlantı kopunca lock bırakılır ve başka
instance yaklaşık bir sonraki saniyelik kontrolde lider olabilir. Lock scope'u
çözümlenen periodic tablosunun OID'sidir; farklı search_path ön ekleri aynı
tablolara yöneliyorsa da tek lider seçilir. Session locking için doğrudan Postgres veya session
pooling kullanın; transaction pooling arkasında scheduler çalıştırmayın.

Beş alanlı standart cron ve `@every 1m` gibi descriptor'lar robfig/cron v3 ile
ayrıştırılır. Varsayılan saat dilimi UTC; `CRON_TZ=Europe/Istanbul 0 9 * * *`
gibi açık bir saat dilimi verilebilir. Hesaplamanın başlangıcı DB saatidir.
İmkânsız takvimler ve bozuk ifadeler kayıt sırasında reddedilir.

Her occurrence işi ve sonraki zaman aynı transaction'da kaydedilir. Occurrence
anahtarı schedule adı + UTC zamanı içerir; tekrar scheduling mevcut işi döndürür.
`conveyor:periodic:` unique key prefix'i scheduler'a ayrılmıştır. Uygulama bu
prefix ile iş eklememelidir. İlerlemenin commit'i sonrası restart aynı noktadan
devam eder. Kesinti sırasında kaçan dönemler **tekrar oynatılmaz**: zamanı gelmiş
her tanım için tek bir iş eklenir ve sonraki zaman DB saatinden sonraki ilk
occurrence olur (tick başına en fazla 32 tanım). Bir gün kapalı kalan dakikalık
bir iş 1440 değil tek bir çalışma üretir, gerçek işlerin önüne yığılmaz.
Enqueued iş gecikebilir, önceki occurrence
çalışırken sonraki başlayabilir; tam zamanında veya çakışmadan yürütme garantisi yoktur.

Upsert aynı spec metni için next_run_at'ı korur; spec değişirse DB saatinden
sonraki occurrence ile başlar. Args/options değişikliği gelecekte oluşturulacak
işlere uygulanır. Enqueued işler korunur. Periodic seçeneklerinde RunAt/UniqueKey
verilemez; zaman ve anahtarı scheduler yönetir. Kalıcı slot deduplication'ı yan
etkiyi exactly-once yapmaz; handler retry/crash nedeniyle yeniden çalışabilir.

## Workflow, DAG ve saga

```go
workflow, err := client.StartWorkflow(ctx, "order", conveyor.Sequence(
    conveyor.WorkflowStep{Name:"payment", Args:PayArgs{OrderID:id}, Compensation:RefundArgs{OrderID:id}},
    conveyor.WorkflowStep{Name:"stock", Args:StockArgs{OrderID:id}, Compensation:ReleaseArgs{OrderID:id}},
    conveyor.WorkflowStep{Name:"shipping", Args:ShipArgs{OrderID:id}},
))
snapshot, err := client.GetWorkflow(ctx, workflow.ID)
```

Tam çalışan ve sonuçlarını doğrulayan örnek `examples/order/main.go` içindedir.
`StartWorkflowTx`, sipariş kaydı ve akışın caller'ın pgx.Tx'i içinde birlikte
commit/rollback olmasını sağlar. Başlangıçta tüm tanım ve yalnız kök işler aynı
transaction'da yazılır. Start metotları workflow başlığını döndürür; adımlar ve
işler için `GetWorkflow` tutarlı bir DB snapshot'ı döndürür.

`Sequence` önceki adıma bağımlılık ekler. DAG için `WorkflowStep.DependsOn`
adım isimlerini belirtin: örneğin ödeme sonrası stok ve fatura paralel,
kargo her ikisine bağımlı olabilir. Verilen liste topolojik sırada olmak zorunda
değildir. Boş/tekrarlanan isimler, bilinmeyen/tekrarlanan bağımlılıklar ve döngüler
DB'ye yazmadan reddedilir. Akışta 1–1000 adım desteklenir. Adımların kuyruğu,
önceliği ve deneme limiti Options ile verilir; RunAt/UniqueKey workflow'a ayrılmıştır.
Paralellik aynı queue/instance concurrency limitlerini kullanır.

Çıktı üreten worker'ı `RegisterStep` ile kaydedin:

```go
err := conveyor.RegisterStep(&workers, func(ctx context.Context, j *conveyor.TypedJob[StockArgs]) (Receipt, error) {
    payment, err := conveyor.DependencyOutput[Receipt](j.Job, "payment")
    if err != nil { return Receipt{}, err }
    return reserveStock(ctx, j.Args.OrderID, payment)
})
```

Output JSON olarak successful job completion ile **aynı transaction'da** yazılır.
Sonraki handler doğrudan bağımlılıklarının committed çıktılarını `Job.Inputs`
veya `DependencyOutput[T]` ile alır. Normal Register kullanan adımın çıktısı null
olarak okunur. Compensation handler'a kendi başarılı adımının çıktısı da verilir.
Geçersiz çıktı encoding'i hata sayılır ve retry edilir. Çıktıların boyutunu
kontrol altında tutun; büyük içerik yerine saklama anahtarı döndürün.

Worker transaction'ı yalnız kendi sonucu içindir. Bakım döngüsü bağımlılıkları
tamamlanmış yeni işleri workflow row lock altında oluşturur. Job insertion,
adım-job bağlantısı ve workflow ilerlemesi tek transaction'dır. Sonuç commit'i
ile bir sonraki adımın oluşturulması arasındaki crash, ilerlemeyi kaybettirmez:
yeni instance DB durumundan devam eder. Birden fazla instance SKIP LOCKED ile
ilerletebilir. Kontrol sırası en son kontrol zamanıyladır; bekleyen eski
workflow'lar yenileri aç bırakmaz. İlerleme aralığı RescueInterval ile aynıdır.

Retryable adım yeniden denenir; **discarded veya cancelled** adım ileri yolu
durdurup workflow'u compensating yapar. Yeni forward iş oluşturulmaz;
available/scheduled/retryable forward işler cancelled yapılır. Running paralel
adımların sonuçlanması beklenir; geç tamamlanan başarılı dal da telafiye katılır.
Lease'i kaybolan dal rescuer ile tekrar pending hale gelince iptal edilebilir.

Başarılı adımların opsiyonel Compensation işleri ters topolojik sırada **tek tek**
çalışır. Bu, stok bırakmanın ödeme iadesinden önce bitmesini sağlar. Bağımsız
dallar arasındaki sıra tanımın kararlı topolojik sırasıdır, duvar saati değildir.
Telafi işi forward adımın queue/priority/max_attempts seçeneklerini kullanır;
aynı lease, retry ve hata geçmişi semantiğine sahiptir. Telafi de limitte başarısız
olursa workflow compensation_failed olur ve hata görünür kalır; otomatik olarak
başarılı sayılmaz veya baştan başlatılmaz. GetWorkflow üzerinden incelenmelidir.

Saga yalnız **completed** adımları telafi eder. Hata döndürmeden veya queue
sonucunu kaydetmeden önce üretilmiş kısmi yan etkilerin temizliği handler'ın
sorumluluğundadır. Telafi tanımlanmamış başarılı adımlar geri alınmaz; compensated
durumu, tanımlanan telafilerin tamamlandığını ifade eder. Context'i dinlemeyen
eski handler dış serviste geç yan etki üretebilir. Bu nedenle hem forward hem
compensation işlemlerinde idempotency ve dış servisin uygun koruma mekanizmaları
gerekir. Saga bir dağıtık transaction veya exactly-once garantisi değildir.

```mermaid
stateDiagram-v2
    [*] --> running
    running --> completed: tüm adımlar başarılı
    running --> compensating: adım discarded / cancelled
    compensating --> compensated: running dallar sonuçlandı ve telafiler tamamlandı
    compensating --> compensation_failed: telafi discarded / cancelled
```

## Testler

```powershell
$env:DATABASE_URL = 'postgres://conveyor:conveyor@127.0.0.1:55432/conveyor?sslmode=disable'
$env:CGO_ENABLED = '1'
go vet ./...
go test -race -count=1 -v ./...
```

DATABASE_URL yoksa Postgres testleri açıklayıcı mesajla **skip** olur; bu bir
tam doğrulama sayılmaz. URL verilmiş ama DB erişilemiyorsa test başarısız olur.
Testler her biri için izole schema açıp kaldırır; mevcut uygulama tablolarını
silmez. Test kullanıcısında schema oluşturma yetkisi gerekir.

Test kapsamı: migration eşzamanlılığı/idempotency, gerçek sipariş + job
commit/rollback ve commit öncesi görünmezlik, iki client ile 60 job'ın birer kez
alınması, queue limitleri, kilitli işi atlama, öncelik, retry zamanı ve hata
geçmişi, discard, panic, bozuk payload, normal drain ve shutdown timeout;
unique enqueue yarışı/rollback, lease kurtarma/limit/eski deneme koruması,
heartbeat, instance'lar arası iptal, zamanlama ve commit sonrası bildirimle uyanma;
cron kaçan dönemleri atlama/atomic cursor, lider bağlantısını keserek devralma, workflow
transaction/çıktı aktarımı, paralel DAG join, ters saga sırası, telafi retry/hatası,
paralel dalın geç başarısı, crash sonrası reconciliation ve bakım adaleti.

### Çökme testi

```powershell
wsl -d Ubuntu -- bash /mnt/d/Personal/conveyor/scripts/crashtest.sh -jobs 100000 -workers 4 -concurrency 16 -kills 20 -seed 42
```

Test ayrı bir schema oluşturur ve COPY ile işleri toplu yükler. Her worker ayrı
OS process'idir; coordinator rastgele process'i Kill ile öldürüp yeniden başlatır.
Handler yan etki tablosuna job ID anahtarıyla `ON CONFLICT DO NOTHING` yazar;
yan etki commit'i ile queue sonucu arasında 5 ms'lik kasıtlı çökme penceresi vardır.
Deneme ledger'ı, yan etkisi yeniden denenmiş işleri de sayar. Sonuçta bütün işler
completed, bütün yan etkiler mevcut ve doğru, kayıp iş sıfır olmalıdır. Test ayrıca
lease kurtarma ve tekrar yan etki denemesinin gerçekleşmiş olmasını şart koşar.

Varsayılan lease 2 sn, heartbeat 400 ms, rescue 100 ms ve deneme limiti 1000'dir;
bunlar testin hızlanması için seçildi. Seed öldürme seçimlerini tekrarlar;
process zamanlaması nedeniyle yeniden denenme sayıları koşular arasında değişir.
Bu test throughput benchmark'ı veya dış servisler için exactly-once kanıtı değildir.
Başarılı koşunun schema'sı temizlenir; başarısız koşunun schema adı inceleme için
yazdırılır ve korunur. Yerel Docker/WSL için derlemede VCS damgası kapatılır.
Kaydedilmiş sonuçlar `NOTES.md` içindedir.

## İlham ve farklar

### Tasarım kararları

| Karar | Neden / alternatif |
|---|---|
| Postgres + caller-owned pgx.Tx | Uygulama verisi ve enqueue birlikte commit olur; ayrı Redis kuyruğu bu transaction'a katılamaz |
| SKIP LOCKED ile kısa claim transaction'ı | Paralel worker'lar kilitli satırı atlar; handler boyunca row lock/transaction tutulmaz |
| Lease + heartbeat + attempt fencing | Process çökünce iş kurtarılır; lease kaybında eski sonuç reddedilir. Dış yan etki için ayrıca idempotency gerekir |
| Kalıcı unique key | Completed işin tekrar enqueue edilmesini de önler; yalnız aktif durumlarda unique index yerine kalıcı deduplication seçildi |
| Cron cursor'ı ve occurrence aynı transaction'da | In-memory takvim yerine crash sonrası replay/catch-up; session advisory lock ile tek scheduler lideri |
| Row-lock ile DAG, ters sırayla saga | Durable reconciliation ve dependency sırası; paralel telafi yerine sırayla telafi daha basit doğrulanır |
| html/template + gömülü htmx | Ayrı React build/deployment zinciri gerektirmez; binary dashboard varlıklarını taşır |
| Prometheus process sayaçları + DB durum gauge'ları | Geçmiş zaman serisini Prometheus tutar; DB kalıcı iş gerçeğini sağlar. Crash aralığında sayaç kaybı olabilir |

### Kaynaklar

Tasarım öncesi incelendi; kaynaklardan kod kopyalanmadı:

- [River transactional enqueue](https://riverqueue.com/docs/transactional-enqueueing)
  ve [retry](https://riverqueue.com/docs/job-retries): Go + Postgres ve uygulama
  transaction'ına katılan enqueue yaklaşımı. Conveyor henüz küçük çekirdek;
  River'ın üretim olgunluğu ve kapsamlı özellikleriyle eşdeğer değildir.
- [Oban job modeli](https://oban.hexdocs.pm/Oban.Job.html): kalıcı durumlar,
  denemeler ve transaction içinde iş ekleme. Conveyor yalnız Go istemcisi sunar.
- [Que](https://github.com/que-rb/que): Postgres kuyruğu, advisory lock tasarımı.
  Conveyor iş alma için SKIP LOCKED kullanır; advisory lock migration'ları
  seri hale getirir ve cron için tek lider seçer.
- [Sidekiq best practices](https://github.com/sidekiq/sidekiq/wiki/Best-Practices):
  küçük JSON argümanları ve idempotent handler gereksinimi. Conveyor Redis yerine
  uygulamanın Postgres transaction'ını kullanır.
- [Oban periodic jobs](https://oban.hexdocs.pm/periodic_jobs.html): tek liderin
  zamanlaması fikri. Conveyor schedule cursor'ını kalıcı tutar ve kaçırılan
  dönemleri sınırlı gruplar halinde yakalar.
- [robfig/cron v3](https://pkg.go.dev/github.com/robfig/cron/v3): cron parsing ve
  Next hesaplaması bağımlılığıdır; in-memory runner yerine Conveyor'ın kalıcı
  Postgres scheduler'ı kullanılır.

Gözlemlenebilirlik tasarımında [Oban telemetry](https://oban.hexdocs.pm/Oban.Telemetry.html)
ve [Sidekiq metrics](https://github.com/sidekiq/sidekiq/wiki/Metrics) incelendi.
Conveyor ölçümleri Prometheus'a sunar; kalıcı zaman serisi veya APM paneli tutmaz.

Ölçümler yerel geliştirme ortamındadır; production kapasitesi/güvenilirliği
veya River/Oban/Que/Sidekiq ile performans eşitliği iddiası yoktur.

## CI ve Godoc

[GitHub Actions workflow](.github/workflows/ci.yml) push, pull_request ve manuel
tetiklemede Ubuntu + Postgres 18 service container kullanır. Go sürümü go.mod
toolchain'inden seçilir; `scripts/test.sh` vet ve race testlerini çalıştırır.
JSON sonuçları `scripts/check-tests` ile doğrulanır: tek bir skip bile hata,
sıfır Postgres testi de hata sayılır. Yerel `go test ./...` DATABASE_URL yokken
entegrasyonları açıklayıcı mesajla atlayabilir; CI/verify script'i buna izin vermez.
Basic, order, monitor -check ve CLI da CI adımları arasındadır. Tam benchmark ve
100.000-job çökme testi CI'da her push'ta çalıştırılmaz; ayrı tekrarlanabilir
ölçüm komutlarıdır.

Workflow ve ortak test script'i yerelde doğrulandı; GitHub-hosted koşu kanıtı
repo push edilip Actions çalışana kadar yoktur.

`example_test.go` Godoc için Register, Sequence, DependencyOutput,
transactional enqueue ve client kurulumu örneklerini içerir. İlk üç örnek
Output kontrolüyle go test tarafından çalıştırılır; DB gerektiren son iki örnek
derlenir, otomatik yürütülmez. Gerçek transaction/worker davranışı Postgres
entegrasyon testleri ve çalıştırılabilir examples programlarıyla doğrulanır.

```powershell
go doc conveyor
go doc conveyor.Client.EnqueueTx
go test -run '^Example' ./...
```

## Çökme testi sonucu

2026-10-13 tarihli 100.000-job kayıtlı koşu:

| İşler | Idempotent yan etkiler | Kayıp | Tekrar denenmiş işler | Yeniden yan etki denemesi | Lease expiry | Süre |
|---:|---:|---:|---:|---:|---:|---:|
| 100.000 | 100.000 | 0 | 240 | 28 | 240 | 46,307 sn |

4 process × 16 handler, 20 rastgele kill/restart, seed=42. Lease=2 sn,
heartbeat=400 ms, rescue=100 ms, max_attempts=1000. DB yan etki commit'inden
sonra queue finish öncesi 5 ms crash penceresi bırakıldı. Unique job ID anahtarı
28 işte tekrarlanan yan etki denemesini tek kalıcı business kaydına indirdi.
Bu kontrol kuyrukta veri kaybı ve idempotent DB sonucu içindir; dış servis
exactly-once veya throughput kanıtı değildir. Sonuç Aşama 3 doğrulamasından
alınmıştır; ham oturum kaydı ve tekrar çalıştırma komutu [NOTES.md](NOTES.md)'dedir.

## Benchmark sonucu

2026-10-13, Intel Core i5-13500H; Windows üzerinde WSL2 Ubuntu ve Docker
29.8.1. WSL/container 16 logical CPU ve yaklaşık 9,7 GiB RAM görüyor;
GOMAXPROCS=16. Go 1.27.2 linux/amd64; Postgres 18.6, shared_buffers=128 MB,
max_connections=100. fsync, synchronous_commit ve full_page_writes **on**.
Postgres verisi Docker named volume ile WSL sanal diskinde; overlayfs Docker
storage driver'ıdır. Fiziksel disk gecikmesi bu ölçümde ayrı karakterize edilmedi.
Makine başka geliştirme process'leriyle paylaşılıyor.

Her worker sayısı için üç bağımsız koşu, koşu başına 200 warmup + 5.000 ölçüm
işi, tek process ve N+4 pool bağlantısı (+2 dedicated LISTEN/scheduler bağlantısı).
Typed no-op handler; metrics/race kapalı, normal kalıcı completion yazımı ve
dayanıklılık döngüleri açık. Yükleme/migration/ısınma ölçüm dışında. Hazır backlog
tek transaction ile yayınlanır; tüm ölçümler Postgres timestamp'lerini kullanır.

| Worker | İş/sn medyan (min–max) | Bekleme p50 / p99 (ms) | Tamamlanma p50 / p99 (ms) | Claim → completion p50 / p99 (ms) |
|---:|---:|---:|---:|---:|
| 1 | 136 (135–143) | 18.595 / 36.510 | 18.598 / 36.513 | 3,24 / 6,76 |
| 4 | 400 (335–405) | 6.196 / 12.382 | 6.200 / 12.386 | 4,84 / 8,67 |
| 16 | 1.086 (1.054–1.164) | 2.309 / 4.545 | 2.316 / 4.552 | 7,49 / 11,65 |
| 64 | 2.880 (2.110–2.943) | 906 / 1.705 | 917 / 1.718 | 8,82 / 18,90 |

Tabloda throughput ve her percentile sütunu üç koşunun **medyanıdır**;
percentile'lar tek bir birleşik örneklemden hesaplanmadı. Bekleme, backlog
yayınından claim'e; tamamlanma, yayından persisted finished_at'e kadardır.
Bu yüzden 1-worker p99 backlog'un neredeyse tüm boşalma süresini içerir;
boş kuyrukta tek iş gecikmesi değildir. Claim → completion JSON decode ve
handler/queue completion sürecini kapsar, salt handler CPU süresi değildir.
finished_at completion transaction başlangıcında yazılır; son commit
acknowledgement süresi ölçüme eklenmez. Throughput iş sayısı / son finished_at
ile backlog yayın zamanı arasındaki süredir; polling bitiş beklemesi eklenmez.

64 worker daha yüksek throughput sağladı fakat üçüncü koşu 2.110 iş/sn'ye düştü.
Bu değişkenlik paylaşımlı ortamda tek sayıdan kapasite garantisi çıkarılamayacağını
gösterir. Sürekli producer yükü, Enqueue hızı, dış servisler ve çok process'li
dağıtım bu ölçümün kapsamına girmez; başka kuyrukların farklı donanım/metotla
verdiği rakamlarla doğrudan kıyas yapılmamalıdır.

[Ham 12 koşu ve ortam raporu](benchmarks/2026-10-13.json),
[tam ölçüm yöntemi](benchmarks/README.md) ve kaynak `examples/benchmark`.
Bütün 60.000 ölçüm işi completed/attempt=1, sıralı payload'lar eksiksiz ve
hata geçmişi boş olarak doğrulandı; başarılı schema'lar temizlendi.

```powershell
wsl -d Ubuntu -- bash /mnt/d/Personal/conveyor/scripts/benchmark.sh -jobs 5000 -workers 1,4,16,64 -repeats 3 -warmup 200 -hardware 'Kendi donanim ve disk bilgilerinizi yazin' -output benchmarks/local.json
```

Docker olmadan DATABASE_URL ayarlayıp `go run ./examples/benchmark` ile de
çalıştırılabilir. Yerel tekrar kayıtlarını paylaşmadan önce donanım notlarını
doldurun; rapor bağlantı URL'sini/parolasını kaydetmez.

## Dashboard, metrikler ve CLI

```powershell
$env:DATABASE_URL = 'postgres://conveyor:conveyor@localhost:55432/conveyor?sslmode=disable'
go run ./cmd/conveyor migrate
go run ./cmd/conveyor stats
go run ./cmd/conveyor job 123
go run ./cmd/conveyor retry 123
go run ./cmd/conveyor cancel 123
go run ./cmd/conveyor discard 123
go run ./cmd/conveyor -addr 127.0.0.1:8080 serve
```

`serve` http://127.0.0.1:8080 adresinde dashboard, `/metrics` adresinde
Prometheus sunar; worker başlatmaz ve migration'ı otomatik uygulamaz.
Argüman bayrakları komuttan önce yazılır. Çıkışlar JSON'dur (`migrate` hariç);
geçersiz komut/ID, bulunmayan iş ve reddedilen aksiyon sıfır olmayan exit üretir.
CLI ve örnekler `DATABASE_URL` bağlantısının search_path'ini kullanır.

Worker + dashboard + metrikler birlikte:

```powershell
go run ./examples/monitor
# HTTP üzerinden otomatik doğrulayıp çık:
go run ./examples/monitor -check
```

Örnek üç e-posta simülasyonu ekler: başarı, ilk denemede hata ve retry,
deneme limitinde discard. Dashboard açık kalır; Ctrl+C worker'ları drain eder.
WSL/Docker üzerinden tüm doğrulama için `scripts/verify.sh` kullanılır.

Dashboard kuyruk/durum filtreleri, ID cursor'ıyla 50 satırlık sayfalar,
5 saniyelik htmx yenileme ve iş detayında argümanlar, çıktı, zamanlar, lease,
workflow bağlantısı ve hata geçmişini gösterir. htmx 2.0.8, CSS ve template'ler
binary içine gömülüdür; CDN erişimi gerekmez. Normal bağlantılar ve formlar
JavaScript olmadan da çalışır. Deneme sayısı ve başarısız denemelerin hata
geçmişi kalıcıdır; her başarılı denemenin ayrı ledger'ı tutulmaz.

Yönetim semantiği:

- `Retry`: yalnız standalone `retryable`, `discarded`, `cancelled` işler hemen
  `available` olur. Attempt ve error geçmişi sıfırlanmaz; limit dolmuşsa
  max_attempts bir artırılır. Completed/running işler yeniden açılmaz.
- Workflow forward ve compensation işlerine manuel retry uygulanmaz; saga
  ilerledikten sonra eski işi açmak çıktı/yan etki tutarlılığını bozar.
  `compensation_failed` için workflow restart API'si henüz yoktur.
- Cancel/discard çalışan işin lease'ini kaldırır. Handler sonraki heartbeat'te
  context iptalini görür; eski sonuç yazımı reddedilir. Zaten yapılmış yan etki
  geri alınmaz. Workflow reconciliation normal hata/telafi yolunu sürdürür.
- Discard terminal işleri değiştirmez ve geçiş hatası verir. Cancel mevcut
  terminal durumu koruyarak idempotent çalışır. Geçişler DB row lock/update ile
  worker claim, heartbeat, completion ve diğer admin çağrılarıyla serialize olur.

Dashboard localhost kullanımı için tasarlandı. Uygulama içine yerleştirirken
`client.DashboardHandler()` ve `client.MetricsHandler()` ayrı mux yollarına
takılabilir; dashboard kök `/` altında özel mux/host bekler. Uygulama veya
reverse proxy kimlik doğrulamayı sağlamalıdır; internete açılacaksa TLS ve
yetkilendirme ekleyin. Form token'ı, Go CrossOriginProtection ve template
escaping aktif; CSRF kimlik doğrulamanın yerini tutmaz. POST hataları 400/403,
bulunmayan iş 404, geçiş reddi 409, DB hatası 503 döner. Server timeout'ları ve
graceful HTTP shutdown `ServeDashboard` içinde sağlanır.

### Prometheus

Worker kurulumunda `Config{Metrics: conveyor.NewMetrics()}` kullanın ve aynı
client'ın `MetricsHandler()` endpoint'ini scrape edin. Registry process'e
özeldir; global registry'ye kayıt yapılmaz. Bir process içindeki client'lar
aynı Metrics nesnesini paylaşabilir; bu durumda tek endpoint expose edin.

| Metrik | Anlam |
|---|---|
| `conveyor_queue_jobs{queue,state}` | Aynı schema'daki tüm instance'ların kalıcı durum sayıları; boş durumlar 0 |
| `conveyor_handler_duration_seconds{queue,kind}` | Input yükleme ve lease supervision dahil handler süresi histogramı; persistence hariç |
| `conveyor_job_outcomes_total{queue,kind,outcome}` | Başarıyla commit edilen worker sonuçları: completed/retryable/discarded |
| `conveyor_retries_total{queue,kind}` | İlkinden sonraki alınmış denemeler; otomatik, rescue ve manuel retry dahil |

Sayaçlar/histogram process yeniden başlayınca sıfırlanır. DB commit ile
Prometheus artışı atomik değildir; crash aralığında eksik ölçüm olabilir.
Lease kaybı ve admin/rescuer kaynaklı terminal geçişler worker outcome olarak
sayılmaz. Kalıcı gerçek durum için queue gauge ve hata geçmişine bakın.
Job ID/argüman label yapılmaz; queue/kind isimlerini sınırlı tutun.
Queue sayımı her scrape'te GROUP BY ile tabloyu tarar; çok büyük geçmişlerde
scrape aralığını artırın. DB sorgusu 5 saniye ile sınırlı; hata halinde scrape
500 verir, yanıltıcı sıfır sayılar sunmaz. Gauge schema genelidir: aynı schema
için bir endpoint seçin veya instance'lar arasında `max` kullanın, `sum` değil.
CLI `serve` worker çalıştırmadığından yalnız kalıcı queue gauge'larını sunar.

Örnek PromQL:

```promql
# İş/sn başarı ve hata oranları (her worker process scrape edilmeli)
sum by (queue) (rate(conveyor_job_outcomes_total{outcome="completed"}[5m]))
sum by (queue) (rate(conveyor_job_outcomes_total{outcome=~"retryable|discarded"}[5m]))
sum by (queue) (rate(conveyor_retries_total[5m]))
# Handler p99
histogram_quantile(0.99, sum by (le, queue) (rate(conveyor_handler_duration_seconds_bucket[5m])))
# Bekleyen kuyruk derinliği; scheduled/future retry işleri de dahil
sum by (queue) (max by (queue, state) (conveyor_queue_jobs{state=~"available|retryable|scheduled"}))
```
