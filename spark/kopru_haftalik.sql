-- Oturum 6 | Ödev: bir hafta önceyle karşılaştırma
-- Bu dosyayı siz dolduruyorsunuz. Çalıştırma, terminalde depo kökünden:
--   bash oturumlar/06/spark.sh -f spark/kopru_haftalik.sql
-- Dosya kendi başına çalışır: ikinci kez çalıştığında aynı tabloyu verir.

-- Adım 1. lake.gold.kopru_haftalik tablosu
-- Kaynak: lake.gold.kopru_saatlik. Her köprü, gün ve saat için bir satır. Kolonlar:
--   kopru, tarih, saat, ort_arac  kaynak tablodaki gibi
--   gecen_hafta                   aynı köprüde, 7 gün önce, aynı saatteki ort_arac
--   fark                          ort_arac - gecen_hafta, bir ondalıkla
-- 7 gün önceki satırı olmayan satırlar tabloya girmez.

CREATE OR REPLACE TABLE lake.gold.kopru_haftalik 
USING iceberg 
AS 
--EXPLAIN
SELECT 
b.kopru, b.tarih, b.saat, b.ort_arac, 
g.ort_arac AS gecen_hafta, 
b.ort_arac-g.ort_arac AS fark 
FROM lake.gold.kopru_saatlik b 
JOIN lake.gold.kopru_saatlik g 
ON b.kopru=g.kopru AND b.saat=g.saat AND g.tarih=date_sub(b.tarih, 7);

SELECT count(*) AS satir, min(tarih) AS ilk, max(tarih) AS son FROM lake.gold.kopru_haftalik;

SELECT count(*) AS dosya, round(avg(file_size_in_bytes) / 1024, 1) AS ort_kb
FROM lake.gold.kopru_saatlik.files;

SELECT count(*) AS dosya, round(avg(file_size_in_bytes) / 1024, 1) AS ort_kb
FROM lake.gold.kopru_haftalik.files;

CREATE OR REPLACE TABLE lake.gold.kopru_haftalik_partition
USING iceberg
PARTITIONED BY (tarih)
AS SELECT * FROM lake.gold.kopru_haftalik;

SELECT count(*) AS dosya, round(avg(file_size_in_bytes) / 1024, 1) AS ort_kb
FROM lake.gold.kopru_haftalik_partition.files;

-- Adım 2. Bakım ekibinin sorusu: gece 03.00'te trafiği haftadan haftaya en çok oynayan köprü
-- Her köprü için saat 3 satırlarında fark'ın mutlak değerinin ortalaması (abs), büyükten küçüğe.

SELECT kopru, round(avg(abs(fark)), 1) AS ort_oynama 
FROM lake.gold.kopru_haftalik 
WHERE saat=3 
GROUP BY kopru 
ORDER BY ort_oynama DESC; 


-- Performans notu. Her sorunun altındaki Cevap satırını doldurun; satırlar -- ile başlar.
-- 1. Spark Adım 1'deki join için hangi stratejiyi seçti? Planın hangi satırında gördünüz, neden bu stratejiyi seçti?
-- Cevap:Spark join için BroadcastHashJoin yöntemini seçti. 
--EXPLAIN çıktısında Physical Plan altında bu satırı gördüm.
--  +- BroadcastHashJoin [kopru#6, saat#8, date_sub(tarih#7, 7)], [kopru#12, saat#14, tarih#13], Inner, BuildRight, false
--lake.gold.kopru_saatlik.files metadata tablosu sorguladığımda, tablonun 1 dosyasından oluştuğu ve boyutunun 208.4 KB (yaklaşık 0.20 MB) olduğunu gördüm. 
--Spark'ta varsayılan otomatik broadcast eşik değerinin (spark.sql.autoBroadcastJoinThreshold) 10 MB olduğunu görmüştük.
-- Tablo boyutu bu değerin çok altında kaldığı için Spark bu küçük tabloyu 
--tüm executor'lara kopyalayarak shuffle maliyetinden kaçınarak ve BroadcastHashJoin'i tercih etti.
--
--
-- 2. lake.gold.kopru_haftalik kaç dosyadan oluşuyor? Bu tabloya partition ekler miydiniz? Neden?
-- Cevap:Metadatan yaptığım kontrollerin sonucu aşağıdaki gibi:
/*dosya   ort_kb
1       276.1
Time taken: 0.265 seconds, Fetched 1 row(s)
Response code
Time taken: 6.631 seconds
dosya   ort_kb
323     3.3*/
--lake.gold.kopru_haftalik 1 dosyadan oluşuyor ve boyutu 276.1 kb
--bunu partitionlı yaparsak 323 dosya ve dosya başı 3.3 kb oluyor.
--Bu tabloya partition eklemezdim. Çünkü boyutu oldukça küçük.
--Bu kadar küçük bir tabloya partition eklemek performansı artırmak yerine azaldır.
-- 3. Adım 2'nin sonucuna göre bakım ekibi geçen haftanın gece trafiğine hangi köprüde en az güvenebilir?
-- Cevap:
--Haftadan haftaya gece trafiğindeki ort_oynama 13.1 ile Yavuz Sultan 
--Selim Köprüsü'nde.
--oynama değerinin bu kadar yüksek olması sebebiyle bir önceki haftanın 
--verisine güvenerek bir sonraki haftayı öngörmek doğru olmayacaktır.
--beklenmedik bir yoğunlukla karşılaşılabileceğinden bu köprüyü seçmek
--riskli olur