# Ölçüm kayıtları

Ham benchmark JSON raporları burada tutulur. README'deki özet, her worker sayısı
için üç ayrı koşunun medyan throughput değerini ve min–max aralığını gösterir.
Latency percentile değerleri de koşu bazında hesaplanır; örnekler birleştirilmez.

Tekrar üretme:

```powershell
wsl -d Ubuntu -- bash /mnt/d/Personal/conveyor/scripts/benchmark.sh -jobs 5000 -workers 1,4,16,64 -repeats 3 -warmup 200 -hardware 'Kendi donanim ve disk bilgilerinizi yazin' -output benchmarks/local.json
```

Metot: Her koşu ayrı schema'da migration uygular; tek process'te N goroutine
worker ve N+4 bağlantılık pool açar. LISTEN/scheduler ayrıca iki bağlantı kullanır.
200 iş ısınma için çalışır. Ardından 5.000 ölçüm işi COPY ile scheduled olarak
yüklenir; tek transaction available yaparak backlog'u yayınlar. Bu transaction
başında alınan Postgres clock_timestamp ortak başlangıçtır. Handler yalnız
JSON decode ve context kontrolü yapar; dış servis veya yan etki yoktur. Normal
claim, completion transaction'ı, lease/heartbeat, listener ve maintenance aktiftir.
Prometheus ölçümü kapalıdır, race detector kapalıdır. İş yükleme/migration/ısınma
ölçüme dahil değildir; available UPDATE ve commit/notify dahil edilir.

- Throughput = iş sayısı / (en son persisted finished_at − release).
- Release-to-claim = started_at − release: backlog beklemesi.
- Release-to-completion = finished_at − release: backlog içindeki tamamlanma.
- Claim-to-completion = finished_at − started_at: claim/handler/completion süreci.
- p50/p99 nearest-rank: sorted[ceil(p*N)-1]. Her koşu ayrı raporlanır.

Worker'lar çalışırken 100 ms arayla completion sayısı sorgulanır; sorgu maliyeti
koşuya dahildir fakat son polling bekleme süresi DB timestamp ölçümüne eklenmez.
finished_at completion transaction'ının başlangıç zamanı olduğundan, commit
acknowledgement'a kadar geçen son süre ölçülmez. Bütün işler completed, attempt=1,
payload sıra numaraları eksiksiz ve error geçmişi boş olmalıdır; aksi halde koşu
başarısız olur. Başarılı schema temizlenir, başarısız schema inceleme için korunur.

Trial sırası: trial 1 için tüm worker sayıları, ardından trial 2 ve trial 3.
Bu hazır backlog drain ölçümüdür; sürekli üretici yükü, idle wakeup gecikmesi,
Enqueue/EnqueueTx hızı, dış servis maliyeti, çok process'li dağıtım veya production
kapasitesi ölçülmez. Donanım sanallaştırılmış ve diğer geliştirme process'leriyle
paylaşımlıdır; sonuçlar başka projelerle doğrudan karşılaştırılmamalıdır.
