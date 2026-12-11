# NYC Taxi & Weather Warehouse
## خطة عمرو لبناء المشروع التاني من أول Git لحد عرض الديمو

**اسم الريبو المقترح** `nyc-taxi-weather-warehouse` · **الإصدار المستهدف** `v1.0.0` · **حالة التسليم** خطة تنفيذ. كل نقاط التسليم لسه مفتوحة.

تخيّل إنك فاتح خريطة نيويورك، واخترت منطقة وتوقيت من ٨ لـ٩ الصبح. عايز تعرف متوسط عدد رحلات التاكسي الأصفر اللي بدأت فيها لما كان فيه مطر، وتقارنه بساعات جافة في نفس التوقيت وأيام أسبوع مشابهة. عشان الخريطة تقول حاجة لها معنى، لازم تحسب كمان الساعات اللي **ما بدأش فيها أي رحلة**. لو اكتفيت بتجميع الرحلات الموجودة، الساعات دي هتختفي والمتوسط هيطلع أعلى من حقيقته.

المشروع هيطلع بثلاث حاجات تقدر تعرضها بنفسك: مستودع فيه سجل الرحلات والطقس بالتفصيل، Airflow بيشغّل التحميل ويقدر يعيد شهر بعينه، ولوحة تشرح المقارنة وتكشف عدد الساعات اللي اتحسبت عليها. ده بيكمّل خبرتك في OrderStream: هنا هتعرض إزاي تعالج ملفات شهرية كبيرة، تصمم **Galaxy Schema**، وتقيس أداء Spark وSQL.

### 1 · نطاق الإصدار وإزاي هنشتغل

| بند | قرار التنفيذ |
|---|---|
| وسيلة النقل | Yellow Taxi فقط. وحدة القياس رحلة مسجلة بدأت في فترة التحليل. هنسمي المؤشر «الرحلات المسجّلة»؛ البيانات لا ترصد طلبات الركوب اللي ما اتحولتش لرحلة. |
| الفترة الأولية | fixture صغير للـCI، ثم يناير 2024 كامل للديمو الأول، ثم يناير–مارس 2024 كاملة للتسليم. فبراير يختبر السنة الكبيسة ومارس يختبر التوقيت الصيفي. سنة كاملة توسعة اختيارية بنفس العقود. |
| الطقس | نقطة مرجعية واحدة للمدينة قرب Central Park عند 40.7812, -73.9665؛ نموذج ERA5 من Open-Meteo. مناطق التاكسي كلها تستخدم نفس تقدير الطقس في الساعة. سمّي الفلتر «طقس المدينة». |
| الأدوات | Docker Compose، Python، PyArrow، PySpark، Airflow، PostgreSQL، Metabase. Data lake محلي على volume مشترك؛ يشتغل من غير حساب سحابي أو مفاتيح مدفوعة. |
| بيئة التشغيل | Windows Terminal ثم `wsl` واستخدم Ubuntu/Bash. لو فضّلت Codespaces زي تنفيذ OrderStream لازم تبدأ بريبو GitHub خاص، وتراجع المساحة قبل تنزيل 3 شهور. المسار المفصّل تحت يبدأ محليًا ويعمل أول push في الآخر. |
| إدارة الجلسات | الشات الرئيسي للقرارات ومراجعة النتيجة. شات التنفيذ يبني مرحلة واحدة كل مرة من التيرمنال. احفظ الخطة كـ`docs/MASTER_PLAN.md` وسجّل آخر مرحلة ناجحة ونتيجة الفحص في `docs/PROGRESS.md`. |
| تكاليف التشغيل | قِس حجم شهر يناير الخام والـsilver والـwarehouse وWAL ومساحة ملفات Spark المؤقتة قبل توسيع الفترة. لو المساحة محدودة شغّل شهر في كل مرة وانشره، ونظّف محاولات التشغيل المؤقتة المكتملة فقط. |

### 2 · مصادر الداتا وعقد كل مصدر

| المصدر | إيه اللي ينزل؟ | حاجات لازم تتحقق منها |
|---|---|---|
| NYC TLC Yellow Trip Records | ملف Parquet شهري. مثال: `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet` | الـParquet footer، SHA-256، حجم الملف، عدد الصفوف، أنواع الحقول، وتوزيع شهر الـpickup الفعلي. الشهر في اسم الملف هو دفعة التحميل. |
| TLC Taxi Zones | جدول CSV يربط LocationID بالـborough واسم المنطقة، وملف حدود المناطق من صفحة TLC | LocationID فريد في lookup. حوّل الحدود إلى GeoJSON بنظام EPSG:4326، واتأكد إن مفتاح كل feature يطابق LocationID في الخريطة. اعزل أكواد المناطق اللي ملهاش شكل هندسي. |
| Open-Meteo Historical Weather | طلب بالساعة لـtemperature_2m وrain وprecipitation وsnowfall، بتوقيت GMT، و`models=era5` | افحص units في الاستجابة، تساوي أطوال المصفوفات، الساعات المطلوبة، ثبات الإحداثيات/النموذج، وعدم تكرار time. خزّن الطلب والاستجابة ومصدر الترخيص والإسناد مع النسخة. |

**مثال لتجربة الطقس على يناير.** الطلب بيشمل يوم زيادة عشان آخر ساعات يناير بنيويورك تقع في فبراير بتوقيت UTC، وكمان عشان قيمة المطر تخص الساعة السابقة لنقطة القياس. وقت التنفيذ ولّد الحدود من المنطقة الزمنية الشهرية بدل تثبيت الأيام يدويًا.

```bash
curl --fail --get 'https://archive-api.open-meteo.com/v1/archive' \
  --data 'latitude=40.7812' --data 'longitude=-73.9665' \
  --data 'start_date=2024-01-01' --data 'end_date=2024-02-01' \
  --data 'hourly=temperature_2m,rain,precipitation,snowfall' \
  --data 'models=era5' --data 'timezone=GMT' --output /tmp/nyc-weather-jan.json
```

ثبت روابط المصادر والإصدارات في `config/sources.yml`. احفظ raw لكل نسخة بخصوصيتها. لو TLC صحّحت ملف قديم يظهر فرق الـhash في سجل التشغيل وتقدر تعيد نشر الشهر بنسخته الجديدة. ملفات الرحلات الشهرية بتنزل عادةً بتأخير حوالي شهرين، وبالتالي حالة «المصدر لسه منزلش» جزء من تصميم الجدولة. [TLC والـdata dictionary والحدود](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) · [تعريف متغيرات الطقس ووحداتها](https://open-meteo.com/en/docs/historical-weather-api)

### 3 · المعمارية من المصدر للوحة

```mermaid
flowchart TD
    T["TLC trips"] --> B["Bronze: original files + manifests"]
    Z["TLC zone lookup and boundaries"] --> B
    W["Open-Meteo hourly archive"] --> B
    B --> S["Spark: clean and align"]
    S --> V["Silver: accepted Parquet"]
    S --> Q["Quarantine: rows and reasons"]
    V --> G["Postgres staging per run"]
    G --> D["Warehouse: dimensions and facts"]
    D --> M["SQL marts: zone by hour"]
    M --> U["Metabase: map and comparisons"]
    A["Airflow scheduler"] --> S
    A --> G
    A --> P["Audit: runs, checks and watermarks"]
```

| الخدمة أو المسار | مسؤوليته | إزاي تتأكد إنه شغال؟ |
|---|---|---|
| `postgres` | قواعد منفصلة `warehouse` و`airflow_meta` و`metabase_app`، ولكل استخدام role. Metabase يدخل warehouse بـreader مسموح له الـmarts. | `pg_isready` واستعلام يوضح اسم القاعدة والـrole. |
| `airflow-init`، `airflow-scheduler`، `airflow-api`، `airflow-dag-processor` | مسار Airflow 3 مع LocalExecutor. الـinit ينفذ migrations. scheduler ينفّذ المهام محليًا في صورة فيها PySpark وJRE وpsycopg. المكونات تشترك في DAGs والإعدادات وعنوان Execution API الصحيح. | الـUI على localhost:8080، DAGs ظاهرة، وtask تجريبية تنتهي فعليًا. |
| `toolbox` | نفس بيئة الوظائف اللي بتستخدمها Airflow؛ تدخل منها للـCLI وتشغّل job أو فحص يدوي. | smoke task تقرأ fixture وتكتب Parquet يقدر scheduler يشوفه على نفس المسار. |
| Spark local | `local[2]` بداية مناسبة للتجربة. Spark process جوه الـtask يقرأ من الـvolume. شغّل job ثقيلة واحدة في نفس الوقت باستخدام Airflow pool. | سجل نسخة Spark وJava وإعدادات الذاكرة وخطة الاستعلام. |
| `lake` | volume مربوط بنفس المسار `/lake` عند كل مكوّن محتاج الملفات. البيانات الأصلية والـsilver والـquarantine فيه. | أوقف الخدمات وشغّلها تاني وتأكد إن manifest وملفاته موجودين. |
| `metabase` | عرض الـmarts. على localhost:3000. إعدادات اللوحة في metabase_app. | health endpoint + كارت يقرأ بيانات حقيقية باستخدام reader. |
| `maps` | HTTP static service يقدم GeoJSON بحجم مناسب، مع CORS للوحة. سجّل URL يقدر المتصفح والبيئة يوصلوله حسب مكان التشغيل. | اعرض feature معروف وتأكد إن لونه يطابق نفس LocationID في جدول النتائج. |

**محليًا** اربط منافذ الواجهات على loopback. خزن إعدادات DB في `.env`. ثبّت tags الصور ونسخ بايثون والمكتبات وJava المتوافقة، واكتبها في README بعد الاختبار. استخدم صورة Airflow موحّدة مع الـconstraints المناسبة لإصدارها. جرّب إقلاع التشغيل قبل كتابة DAGs الكبيرة. لو مساحة الذاكرة محدودة، اقفل Metabase أثناء أول backfill.

### 4 · تخطيط الـlake وتتبع مصدر كل صف

```text
/lake/bronze/taxi/yellow/month=2024-01/sha256=<hash>/trips.parquet
/lake/bronze/weather/site=central_park/month=2024-01/sha256=<hash>/response.json
/lake/bronze/zones/version=<hash>/lookup.csv
/lake/bronze/zones/version=<hash>/boundaries.geojson
/lake/silver/trips/source_month=2024-01/build=<build_id>/
/lake/silver/weather/source_month=2024-01/build=<build_id>/
/lake/quarantine/source_month=2024-01/build=<build_id>/
/lake/work/<run_id>/<attempt>/
```

1. نزّل كل ملف لاسم مؤقت. بعد ما يتأكد الحجم والبصمة وصحة المحتوى انقله لنفس الـfilesystem بـatomic rename وسجّله في manifest. لو التحميل اتقطع، الملف المؤقت ما يدخلش التحليل.
2. الـmanifest يسجّل المصدر، الشهر، URL أو query params، وقت التنزيل، hash، حجم، schema fingerprint، عدد صفوف، ومكان الملف. `build_id` مشتق من بصمات المدخلات ونسخة قواعد التحويل. `run_id` بيمثّل محاولة التشغيل.
3. TLC ما بتديكش مفتاح رحلة مضمون في الأعمدة المستخدمة. احتفظ بكل صف مصدري. في طبقة قراءة Parquet استخدم PyArrow على row groups وأنت بتقرأ الدفعة؛ ألحق `row_group` و`row_in_group` قبل أي filter أو repartition. اكتب النسخة الوسيطة على دفعات للقراءة بـSpark. المفتاح الثابت `(source_hash,row_group,row_in_group)`. الصفوف المتشابهة تتعدّ كصفوف مصدرية مستقلة، مع عدّاد تشخيص للتشابه. متستخدمش hash القيم وحدها لإسقاط الرحلات.
4. كل محاولة مهمة تنتج ملفات منفصلة. مرّر في Airflow XCom معرفات وpaths وأعداد صغيرة فقط. المخرجات المعتمدة هي المشار لها في `ops.published_month` بعد الـcommit. قارئ الـsilver يختار النسخة من الـmanifest عشان ما يعدّش نسختين من الشهر.

### 5 · عقد التحويل في Spark

| الحقل أو الحالة | قاعدة التحويل |
|---|---|
| `tpep_pickup_datetime` و`tpep_dropoff_datetime` | افحص logical type في Parquet ولقطة من القيم قبل التحويل. لعقد 2024 تعامل مع الـwall clock المحلي وفق America/New_York. احتفظ بالقيمة الخام والمحلية. عيّن UTC صراحة عند إنتاج اللحظة المطلقة، واختبر القراءة على Spark وArrow بنفس أمثلة الحدود. |
| ساعة الرحلة | `hour_start_utc = floor(pickup_utc, hour)`. اشتق date/hour/weekday المحلية من نفس اللحظة. اربط على مفتاح UTC فريد. اضبط `spark.sql.session.timeZone=UTC` وخلي تحويل المنطقة ظاهر في الكود. |
| وقت ملتبس | ساعة الخريف 01:xx لها احتمالان لو المصدر ما بيديش offset، وساعة الربيع المحلية المحذوفة غير صالحة. حوّل الحالتين إلى quarantine بسبب محدد لو محتاجهما لتعيين pickup أو dropoff. اختبر 2024-03-10 و2024-11-03 في fixture حتى لو نوفمبر خارج الإصدار. |
| نطاق الشهر | رحلة pickup بره شهر الملف تُعزل بسبب `pickup_outside_source_month`. رحلة بدأت آخر يوم وخلصت بعد منتصف الليل تفضل في شهر البداية. سجّل أثر السياسة بالأعداد. |
| المسافة والوقت | miles من `trip_distance`، ومدة بالدقايق من فرق لحظتي UTC. ارفض نهاية قبل البداية ووقت أساسي ناقص. احتفظ بصفر المسافة أو الزمن بعلامة جودة واستبعده من مقاييس السرعة. |
| المبالغ | خزّن `fare_amount` و`total_amount` كـdecimal(14,2) بالدولار. احتفظ بالقيم السالبة كـadjustments وبلّغ عددها. صمّم مقياس متوسط الأجرة على fare_amount ≥ 0 فقط وسجّل المقام. مقياس total الموقّع يحتفظ بالإشارة. |
| المناطق | استخدم PULocationID وDOLocationID ومعجم TLC. الكود غير الموجود يروح لمفتاح Unknown مع الاحتفاظ بالكود الخام. أكواد TLC الخاصة المكتوبة في المعجم تحتفظ بهويتها، وتستبعد غير القابل للرسم من الخريطة فقط. |
| تغير الـschema | الحقول المطلوبة للربط والمقاييس لها أسماء وأنواع صريحة. عمود إضافي يتسجل ويُحتفظ به في raw. عمود مطلوب اختفى أو تغير لنوع غير آمن يوقف الشهر قبل النشر. الأعمدة الاختيارية تُملأ NULL عند غيابها. |

**عقد الساعة للطقس:** قراءة المطر عند 15:00 UTC تمثل التراكم خلال الساعة السابقة، فحدّد `hour_start_utc=14:00` لرحلات [14:00,15:00). لدرجة الحرارة استخدم قراءة بداية الفترة 14:00. اعمل الربط داخل جدول الطقس أولًا ثم اربط الرحلات بمفتاح الساعة. خزّن الوحدة ووقت كل قراءة. قيّد كل شهر على [منتصف ليل نيويورك أول الشهر، منتصف ليل أول الشهر التالي) بعد تحويل الحدّين إلى UTC. احسب ساعات يناير 744 وفبراير 696 ومارس 743 سنة 2024. استعمل ساعات حقيقية متتابعة في UTC لبناء التقويم.

**فئات المقارنة:** `wet` لما rain_mm > 0، و`dry` لما precipitation_mm = 0، و`other_precip` لما فيه هطول من غير مطر سائل. NULL يدخل `unknown`. لو مصدر الطقس فوّت ساعة، احتفظ بالرحلات وسجّل نقص التغطية؛ خطة الإصدار تشترط وجود كل ساعات الربع بقيم صالحة للمطر والهطول قبل النشر الرسمي. اختبر الفرق بين «صفر مطر» و«قراءة ناقصة».

### 6 · تصميم الـData Warehouse

الـschema **Galaxy / Fact Constellation** فيه حقيقتين بحبّتين مختلفتين. رحلة واحدة في `fact_trip`، وساعة طقس واحدة لكل نقطة في `fact_weather_hour`. البعد المشترك `dim_hour` بيربط الاتنين. لو جمعت mm المطر بعد join على ملايين الرحلات، ساعة فيها 500 رحلة هتتعدّ 500 مرة. عشان كده الـmart يجمع الرحلات حسب الساعة والمنطقة الأول، ويجيب الطقس مرة واحدة لكل ساعة ونقطة.

```mermaid
erDiagram
    DIM_ZONE ||--o{ FACT_TRIP : pickup
    DIM_ZONE ||--o{ FACT_TRIP : dropoff
    DIM_HOUR ||--o{ FACT_TRIP : pickup_hour
    DIM_HOUR ||--o{ FACT_WEATHER_HOUR : describes
    DIM_WEATHER_SITE ||--o{ FACT_WEATHER_HOUR : represents
    DIM_PAYMENT ||--o{ FACT_TRIP : classifies
```

| الجدول | الـgrain والمفاتيح | الحقول أو القرار |
|---|---|---|
| `dwh.dim_zone` | صف لكل LocationID، وUnknown مستقل | zone_name، borough، service_zone، is_mappable. اعتمد نسخة lookup واحدة مثبّتة للربع وثبّت تحديث الأسماء بسياسة Type 1. تغيير حدود المناطق مستقبلًا يحتاج قرار إصدار. |
| `dwh.dim_hour` | PK = hour_start_utc من نوع timestamptz | local_date، local_hour، iso_weekday، month_start_local، utc_offset_minutes؛ ساعة الخريف المتكررة ليها مفتاحان. |
| `dwh.dim_weather_site` | PK = site_key | اسم النقطة، lat/lon المطلوبة، النموذج، ووصف حدود التغطية. احفظ إحداثيات الخلية المسترجعة في manifest. |
| `dwh.dim_payment` | صف لكل code مفسر في TLC dictionary + غير معروف | نوع الدفع ووصفه. احتفظ بالكود الخام. |
| `dwh.fact_trip` | صف لكل رحلة مقبولة؛ PK يتضمن `source_month,source_hash,row_group,row_in_group` | pickup/dropoff keys، pickup_hour FK، payment key، الطوابع الزمنية، distance_miles، duration_seconds، fare_amount، total_amount، flags، build_id. تقسيم PostgreSQL RANGE على source_month، partition لكل شهر. |
| `dwh.fact_weather_hour` | PK = (site_key,hour_start_utc) | temperature_c، rain_mm، precip_mm، snow_cm، weather_class، source_month المحلي، build_id. |
| `mart.zone_hour` | PK = (zone_key,hour_start_utc) للـsite المحدد في v1 | trips، signed_total_amount، eligible_fare_sum/count، sum_duration/count، weather_class. |
| `mart.weather_comparison` | صف لكل منطقة وشهر ويوم أسبوع محلي وساعة محلية وفئة طقس | عدد ساعات الملاحظة، مجموع الرحلات، متوسط رحلات لكل ساعة. خليه view على zone_hour. |
| `ops.input_file / ops.pipeline_run / ops.quality_result / ops.published_month` | كل ملف، محاولة، فحص، وشهر منشور له سجل | run/build IDs، expected/actual، الحالة ومدة المراحل، error، روابط الـmanifest. UNIQUE للشهر المنشور. |

**بناء الـmart:** اعمل تقاطع المناطق القابلة للرسم مع كل ساعة منشورة ثم LEFT JOIN على مجموع الرحلات، وCOALESCE(trips,0). الطلبات ذات الـpickup غير القابل للرسم تظهر في إجمالي المدينة وفي تقرير خارج الخريطة. DQ يقارن إجمالي المدينة = مجموع المناطق المرسومة + الرحلات خارجها. خزن إجمالي المدينة من الـfact أو mart مستقل. إجمالي المطر للمدينة يتجمع من fact_weather_hour مباشرة.

**العرض والمقامات:** في stratum واحد (شهر، منطقة، يوم أسبوع، ساعة محلية)، احسب `wet_rate = wet_trips / wet_hours` ونفسها للجاف. النسبة `100 × (wet_rate − dry_rate) / dry_rate`. لما أحد المقامين صفر أو dry_rate صفر اعرض «غير متاح». لو بتعرض متوسط على أكتر من stratum استخدم الأوزان نفسها للحالتين، مثل عدد ساعات التقويم في الخلايا اللي فيها النوعين، واظهر التغطية. بديل أبسط في v1 إن كارت المقارنة يفرض اختيار stratum واحد. المقارنة وصفية للرحلات المرصودة، والطقس نموذج مدينة واحد.

**التحميل الآمن:** اكتب ناتج Spark كملفات staging لكل محاولة؛ انقل البيانات streaming إلى جداول `stg` باستخدام COPY وrun_id. افحص المفاتيح والصفوف والـsums هناك. في transaction واحدة: خد advisory transaction lock للشهر، تحقق إن نسخة الشهر المنشورة هي اللي بدأ عليها الـrun، حدّث الأبعاد، استبدل بيانات الشهر المستهدف في الحقائق والـmart وابنِ أصفار الساعات، شغّل فحوص النشر، ثم حدّث published_month واعمل commit. خطأ في أي مرحلة يعمل rollback للقارئ. فشل بعد commit وقبل تأكيد Airflow يتحل بقراءة build_id؛ لو مطابق أعد المطابقة واعتبرها ناجحة. الـruns اللي بتحمّل إصدار lookup مختلف محتاجة إعادة بناء الفترة المتأثرة. استعمل parameterized SQL للبيانات وتحقق من month قبل توليد اسم partition.

### 7 · Airflow DAGs والـedges بين المهام

عندك **3 DAGs**. الأولى تجهّز مرجع المناطق، التانية تنفّذ الشهر من أوله لآخره، والتالتة تتابع اكتمال البيانات المنشورة. اعمل الوظائف كـPython modules لها CLI، والـDAG ينادي نفس الكود. قراءة الملفات الكبيرة والاتصالات الخارجية تحصل وقت تشغيل task؛ خلي ملف تعريف الـDAG نفسه خفيف وقت الاستيراد.

| Dag ID | تشغيلها ومدخلاتها | المهام وعلاقة الاعتماد |
|---|---|---|
| `taxi_zone_reference` | يدوي أول مرة وعند اعتماد نسخة جديدة | fetch_lookup وfetch_boundaries بالتوازي، ثم validate_keys → build_geojson → publish_reference. آخر خطوة تنشر نسخة ثابتة ويرجع ref_version. |
| `taxi_weather_monthly` | تشغيل يدوي بـtarget_month، أو جدول شهري الساعة 06:00 UTC يوم 15 لمعالجة الشهر السابق بثلاثة شهور تقويمية بالنسبة لشهر وقت الجدولة. مثال تشغيل 15 أبريل يستهدف يناير. | الرسم تحت. resolve_month يثبت الشهر والـref_version والـconfig. استخدم timetable صريح ووقت التشغيل المجدول، وخلّي manual/backfill يمرّر الشهر صراحة. |
| `taxi_warehouse_audit` | يوميًا 08:00 UTC أو يدويًا بعد backfill | read_expected_months → check_published_versions → reconcile_totals → write_audit. يسجل missing/late/check_failed وتظهر الحالة في الـUI والـops. |

```mermaid
flowchart TD
    R["Resolve month and reference"] --> T["Fetch TLC parquet"]
    R --> W["Fetch hourly weather"]
    T --> C["Validate and clean trips"]
    W --> H["Validate and align hours"]
    C --> S["Stage trips"]
    H --> F["Stage weather"]
    S --> G["Check counts, keys and coverage"]
    F --> G
    G --> P["Publish facts and marts"]
    P --> V["Verify active month"]
```

**قرارات التشغيل اللي لازم تظهر في الكود**

- `resolve_month` يقبل YYYY-MM داخل نطاق مدعوم. في تجربة البورتفوليو النطاق 2024-01..2024-03. تحكم في الجدولة بمتغير `SCHEDULE_ENABLED` أو pause بعد الديمو؛ الـaudit يقيس الشهور المفعّلة اللي ميعاد نشرها حلّ. التوسعة لشهور جديدة تحصل بتغيير الـconfig. `catchup=False` في الإعداد الافتراضي عشان أول تشغيل ما ينزّلش سنين.
- الـDAG الشهرية تقرأ النسخة المعتمدة من مرجع المناطق. لو مفيش نسخة اخرج بخطأ واضح يقول شغّل taxi_zone_reference. في الإنتاج التجريبي ممكن تعمل refresh للمرجع في run منفصل، وrun الشهر يحتفظ بالنسخة اللي بدأ عليها.
- `max_active_runs=1` للـDAG الشهرية في النسخة المحلية، وpool باسم `spark_local` فيه slot واحدة لمهام Spark. الـfetch tasks ينفع تشتغل بالتوازي. خد lock الشهر جوه قاعدة البيانات كمان عشان الـCLI والـDAG ممكن يلتقوا.
- retry للتنزيل عند 429 و5xx وانقطاع الشبكة مع backoff وحد أقصى وtimeout. لو ملف الشهر 404 سجّل `waiting_source` وافشل الـrun مع رسالة قابلة لإعادة التشغيل، والـaudit يبلّغ الشهر المتأخر لحد وصوله. Retry بعد نشر الملف أو شغّل backfill تاني. تغيّر schema يكسر العقد وبيحتاج إصلاح واضح قبل retry.
- `scripts/backfill.sh FROM TO` يمر على الشهور بالترتيب، يطلق DAG run بمعرّف فريد ويتابع حالته لحد success بمهلة، ثم يبدأ الشهر اللي بعده. عند الفشل يرجع exit غير صفر مع اسم الشهر والـrun ID. الوضع `--force` يعيد التحويل بنفس المدخلات لأغراض الاختبار. إصدار المصدر اتغير؟ شغّل `--refresh-source` لإعادة فحص المدخلات واعتماد الـhash الجديد.
- ما تخليش task تسجيل status بـ`all_done` هي الورقة الوحيدة في الرسم، عشان فشل التحميل يبان في حالة الـDAG. خلي verify_active_month ورقة بنجاح مشروط بكل upstream، وسجّل الأخطاء في callback أو مسار ما يغيّرش النتيجة. [Airflow Dag Runs](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dag-run.html)

### 8 · شكل الريبو وعقود الأوامر

```text
nyc-taxi-weather-warehouse/
  compose.yaml                  .env.example               .gitignore
  README.md                     requirements.lock
  docker/                       config/sources.yml         config/project.yml
  dags/taxi_zone_reference.py   dags/taxi_weather_monthly.py
  dags/taxi_warehouse_audit.py
  src/ingest/                   src/transform/             src/warehouse/
  src/quality/                  src/cli.py
  sql/migrations/               sql/marts/                 sql/checks/
  scripts/                      tests/fixtures/            tests/integration/
  docs/MASTER_PLAN.md           docs/PROGRESS.md           docs/architecture.md
  docs/data_dictionary.md       docs/dashboard/            docs/evidence/
  .github/workflows/ci.yml
```

أسماء أوامر `scripts/` تحت هي **مطلوب يتبني في مرحلته**. مثال `bash scripts/run-month.sh 2024-01` معناه إن شات التنفيذ يكتب السكريبت الأول. اعمل كل wrapper رفيع ينادي وظيفة واحدة، يرجع exit code صحيح، ويطبع run_id والـlog path. خلي `scripts/verify-month.sh` يقرأ المصدر أو الـmanifest المستقل مع أرقام الـwarehouse؛ استعلامين على نفس جدول الـmart مش كفاية لإثبات المطابقة.

### 9 · خطوات التنفيذ من إنشاء الريبو لحد GitHub

#### CP-00 · الريبو المحلي وسجل التقدم

افتح Ubuntu من Windows Terminal، وشغّل الأوامر في فولدر جديد. Docker Desktop لازم يبقى شغال وWSL integration مفعّلة.

```bash
git --version
docker compose version
docker info --format '{{.ServerVersion}}'
gh --version
mkdir -p ~/projects/nyc-taxi-weather-warehouse
cd ~/projects/nyc-taxi-weather-warehouse
git init -b main
mkdir -p docker config dags src/{ingest,transform,warehouse,quality} sql/{migrations,marts,checks} scripts tests/{fixtures,integration} docs/{dashboard,evidence} .github/workflows
printf '# NYC Taxi & Weather Warehouse\n' > README.md
printf '# Progress\n' > docs/PROGRESS.md
cat > .gitignore <<'IGNORE'
.env
.env.*
!.env.example
.venv/
__pycache__/
.pytest_cache/
.runtime/
lake/
logs/
spark-warehouse/
metastore_db/
IGNORE
```

انسخ الملف ده إلى `docs/MASTER_PLAN.md`. اعمل commit، ثم ابدأ الفرع المحلي.
```bash
git add README.md .gitignore docs
git commit -m "docs: define NYC taxi weather warehouse architecture"
git switch -c build/taxi-weather-v1
git status --short --branch
```
**اقفل المرحلة لما** يبقى فيه أول commit والفرع الصحيح والخطة موجودة.

#### CP-01 · تشغيل البنية التحتية

ابنِ Compose والصور وملف `.env.example` وسكربت `scripts/bootstrap.sh`. استخدم نفس صورة التنفيذ في الـscheduler والـtoolbox. الـbootstrap ينشئ `.env` لو ناقص، يجهز قواعد البيانات والمستخدمين، ويعمل migrations قابلة للتكرار، وينتظر الصحة بمهلة. افصل إعداد الـDWH عن metadata migrations. اختبر mount وpermissions من مستخدم Airflow جوه الحاوية.

```bash
cp .env.example .env
docker compose config --quiet
bash scripts/bootstrap.sh
docker compose ps
docker compose run --rm toolbox spark-submit --version
docker compose exec -T airflow-scheduler airflow version
```
**دليل القبول:** UI تفتح، Spark يكتب ويقرأ fixture، وإعادة bootstrap تحتفظ بالبيانات. سجّل الـversions والمساحة الحرة وذاكرة Docker المتاحة. commit: `infra: bootstrap analytics and orchestration services`.

#### CP-02 · الملفات الخام والـmanifest

ابدأ بمرجع المناطق، ثم نزّل يناير. اكتب HTTP streaming download مع validation، retries وhash. سجل byte count وschema وrow groups. خلّي `profile-month.sh` يقرأ عينات وحدود الوقت والأكواد والقيم المفقودة ويكتب ملخصًا صغيرًا من غير رفع الملف الخام.

```bash
bash scripts/fetch-zones.sh
bash scripts/fetch-month.sh 2024-01
bash scripts/profile-month.sh 2024-01
```
**دليل القبول:** URI وhash موثقين لكل مدخل، ملف الطقس يغطي آخر ساعة من الشهر، ونفس التحميل من الكاش يدي نفس البصمات. اختبر تنزيل ناقص في fixture؛ الـmanifest ما يعتمدوش. commit: `feat: ingest versioned taxi weather and zone sources`.

#### CP-03 · Spark والـsilver والصفوف المعزولة

نفّذ mapping الحقول وUTC والمفاتيح المكانية، وسبب رفض أساسي واحد لكل صف مرفوض بحيث معادلة العد واضحة. استخدم test fixtures قبل الملف الكامل. اعمل unit tests لتطابق المبالغ بعد التحويل، وقت DST، الفرق بين المطر والهطول، وعدم إسقاط duplicates المشروعة. قارن `rows_read` بـParquet metadata.

```bash
bash scripts/test.sh unit
bash scripts/transform-month.sh 2024-01
bash scripts/check-silver.sh 2024-01
```
**دليل القبول:** raw = accepted + quarantined، المفاتيح المصدرية فريدة، وweather فيه 744 ساعة فريدة مطلوبة في يناير. سجّل أكتر 3 أسباب استبعاد وأعدادها الفعلية. commit: `feat: build traceable Spark trip and weather datasets`.

#### CP-04 · أبعاد وحقائق المستودع

اكتب SQL migrations مرقمة مع سجل تطبيق؛ جهّز schemas والأدوار والـPK/FK والـpartitions. اعمل التحميل بـCOPY إلى staging ثم النشر حسب قسم 6. حدّث إحصائيات الجداول بعد التحميل بـANALYZE. احتفظ بفحوص count وsum بالدقة المالية على accepted قبل وبعد النشر.

```bash
bash scripts/migrate.sh
bash scripts/load-month.sh 2024-01
bash scripts/verify-month.sh 2024-01
```
**دليل القبول:** FK سليم لكل صف، عدد fact_trip = accepted، مجموع total_amount الموقّع متطابق مع silver، وصف طقس واحد للنقطة لكل ساعة. سجّل سياسة NULL والتقريب بنفس التعريف على الناحيتين. commit: `feat: publish monthly trips and hourly weather into warehouse`.

#### CP-05 · الـmarts والحسابات

نفّذ grid الساعات والمناطق، التقرير المنفصل للمناطق غير المرسومة، وview المقارنة. خلي النشر الذري في CP-04 يبني الـmarts داخل نفس transaction قبل اعتماد النسخة. اعمل fixture الاختبار اللي تحت في DB معزولة. اعرض SQL واضح في docs/dashboard لكل KPI وعرّف مقامه.

```bash
bash scripts/migrate.sh
bash scripts/test.sh marts
bash scripts/load-month.sh 2024-01 --force
bash scripts/verify-month.sh 2024-01
```
**دليل القبول:** الـmart بيظهر ساعة الصفر، ومجموع الرحلات متطابق بعد ضم المناطق خارج الخريطة، ومطر المدينة لا يتضاعف مع عدد الرحلات. commit: `feat: model zone hour demand and weather comparisons`.

#### CP-06 · جدولة Airflow وتشغيل المهام من التيرمنال

اكتب الـ3 DAGs والـwrappers من قسم 7. bootstrap في الإصدار ده يجهّز الـpool ويظهر أخطاء import لو فيه. ابدأ بمرجع المناطق ثم يناير من خلال Airflow، وبعده audit. أوامر التشغيل اليدوية والـscheduled runs لازم تنادي نفس الـjobs.

```bash
docker compose exec -T airflow-scheduler airflow dags list
docker compose exec -T airflow-scheduler airflow dags list-import-errors
bash scripts/run-zones.sh
bash scripts/run-month.sh 2024-01
bash scripts/run-audit.sh
```
**دليل القبول:** بدون أخطاء import، الـruns المطلوبة تنتهي success، والـUI بتعرض edges والفروع، وكل task log فيه الشهر وrun_id. غيّر مصدر fixture إلى ملف غير موجود وتأكد إن الـDAG فعلًا فشلت وسجلت السبب. commit: `feat: orchestrate monthly loads reference data and audits`.

#### CP-07 · الـbackfill وتشغيل 3 شهور

شغّل الشهور بالترتيب من التيرمنال. قبل كل شهر سجّل input hashes والمساحة، وبعده اقرأ التقرير. راجع إن عدد ساعات مارس 743 وإن مفيش local hour 02:00 يوم انتقال الربيع في تقويم نيويورك. شهر فبراير فيه 29 يوم.

```bash
bash scripts/backfill.sh 2024-01 2024-03
bash scripts/verify-month.sh 2024-01
bash scripts/verify-month.sh 2024-02
bash scripts/verify-month.sh 2024-03
bash scripts/run-audit.sh
```
**دليل القبول:** 3 سجلات published_month، **2183 ساعة طقس** لنقطة واحدة في الربع، وتقارير مطابقة لكل شهر. سجّل counts الفعلية من ملفاتك، وفي أي refresh قارن الهاش قبل الأرقام. commit: `docs: record first quarter backfill and reconciliation`.

#### CP-08 · الاعتمادية وماذا يحصل عند الفشل؟

اعمل أوامر `scripts/test.sh recovery` ضد قاعدة وvolume اختباريين. امشِ على الجدول وسجّل الحالة قبل وبعد. استخدم صفوف fixture معدودة تقدر تراجعها يدويًا.

| التجربة | النتيجة اللي تثبت سلامة التصميم |
|---|---|
| نفس المدخلات ونفس النسخة مرتين | المفتاح المنشور والعدد والقيمة المالية ثابتين. جرّب force rebuild كمان عشان تثبت إن مسار الاستبدال نفسه سليم. |
| تغير نسخة ملف شهر | نشر الشهر المنقّح مرة واحدة، بقاء raw القديم، وثبات الشهور المجاورة. |
| سقوط أثناء COPY أو قبل commit | اللوحة تقرأ الإصدار السابق كامل، وإعادة المحاولة بنجاح تنشُر الجديد مرة واحدة. |
| سقوط بعد commit قبل تسجيل نجاح task | retry يكتشف build_id المنشور، ويُرجع نجاحًا بعد المطابقة. |
| staging فيه ساعة طقس مكررة/ناقصة | فحص التفرد أو التغطية يفشل، ويبقى الإصدار المنشور السابق متاحًا. |
| ملف شهر اتأخر ثم ظهر | waiting_source مع سبب واضح، وbackfill للشهر المتأخر ينجح من غير تكرار الأشهر اللي خلصت. |
| تشغيلان لنفس الشهر | الـlock وفحص النسخة يمنعوا محاولة قديمة تستبدل نسخة أحدث. |

**قبول المرحلة:** تقرير فيه مدخلات كل تجربة، الأوامر، expected وactual ونتيجة النجاح. commit: `test: verify atomic publication retries and corrected inputs`.

#### CP-09 · قياس أداء Spark والـWarehouse

اعمل استعلام ثابت: «عدد الرحلات ومجموع الأجرة في مناطق اختيارية خلال يناير» على نفس بيانات الربع. اعمل نسخة Parquet مسطحة ونسخة مقسمة بالشهر بنفس schema والمحتوى والضغط تقريبًا، واقرأ من جذر كل dataset بفلتر الشهر. فعّل `explain("formatted")` وسجّل PartitionFilters، عدد الملفات/البايتات المقروءة لو متاح، زمن التنفيذ، وعدد صفوف النتيجة. لو جربت broadcast لجدول المناطق سجّل الخطة الفعلية؛ Spark ممكن يختاره تلقائيًا في الـbaseline.

في PostgreSQL قارن الاستعلام اللي بيجمّع fact_trip مباشرة بالـmart على نفس النطاق، والمقارنة تكون لنفس الأرقام. استعمل `EXPLAIN (ANALYZE, BUFFERS)` للاستعلامات القرائية، وافحص أي partitions اتقرت وهل الفهرس أفاد. قِس مرة إحماء ثم 3 تكرارات لكل اختيار بالتبادل، وانشر الوسيط مع وصف الكاش والجهاز والـversions وحجم المدخلات. سجّل trade-off بين سرعة القراءة ومساحة الـmart وزمن بنائه، ولو التحسين ما كسبش في حجم التجربة اكتب النتيجة الفعلية.

```bash
bash scripts/benchmark.sh 2024-01 2024-03
```
**دليل القبول:** ملف `docs/evidence/benchmark.md` فيه SQL، والخطط قبل وبعد، ومطابقة النتائج، والأزمنة الفعلية بوحداتها. [Spark SQL tuning](https://spark.apache.org/docs/latest/sql-performance-tuning.html) · [PostgreSQL partitions](https://www.postgresql.org/docs/current/ddl-partitioning.html)

#### CP-10 · Dashboard وخريطة تفاعلية

| الكارت | المصدر | إيه اللي تشوفه؟ |
|---|---|---|
| الرحلات المسجلة وإجمالي المبالغ | mart لإجمالي المدينة | العدد والإجمالي الموقّع بالدولار ضمن الفترة. |
| خريطة pickup zones | mart.zone_hour + حدود TLC | عدد الرحلات لكل منطقة مع فلتر الشهر وفئة الطقس؛ الألوان مبنيّة على LocationID، وملاحظة بعدد الرحلات خارج الخريطة. |
| مقارنة الساعات الممطرة والجافة | mart.weather_comparison | معدل لكل ساعة ونسبة التغير والمقامين؛ فلتر منطقة وشهر ويوم أسبوع وساعة. |
| منحنى الرحلات بالساعة | mart.zone_hour | الرحلات على خط زمني فيه ساعات الصفر وعلامة للمطر. |
| متوسط الأجرة ومدة الرحلة | مجموع البسط على مجموع المقام | مقارنة المنطقة عبر فترات من غير الوقوع في متوسط المتوسطات. |
| صحة البيانات | view تعرض المسموح من ops | آخر شهر منشور، عدد المرفوضات، تغطية الطقس وآخر مطابقة. |

فعّل custom region map من إعدادات Metabase. حدّد URL الـGeoJSON ومفتاح LocationID والاسم المقروء. وحّد نوع المفتاح بين ناتج SQL والـfeature property في الديمو. جرّب منطقة معروفة من SQL وافتحها بنفسك على الخريطة. احفظ استعلامات الكروت وتعريف الفلاتر وصورة عامة وصورة مقارنة فيها عدد الساعات. [دليل الخرائط المخصصة](https://www.metabase.com/docs/latest/configuring-metabase/custom-maps)

**دليل القبول:** تغيير فلتر الشهر والمنطقة يغيّر الكروت المرتبطة، وأرقام منطقة مختارة تطابق SQL. احفظ خطوات إعادة بناء اللوحة على instance فاضية. commit: `feat: add NYC zone map and weather dashboard guide`.

#### CP-11 · تجربة clone جديد وCI

اكتب `scripts/smoke.sh` يجهز الـfixture في بيئة معزولة، يشغّل الـpipeline من الـDAG، وينفذ فحوص `expected.json`. خلي CI على GitHub Actions يبني الصورة، يشغّل unit وDAG import وsmoke على المدخلات الصغيرة المحلية. تشغيل الربع الحقيقي له دليل منفصل في README. أضف `scripts/bootstrap.sh --ci` للخدمات المطلوبة فقط. لو بتستخدم منافذ ثابتة اقفل تشغيل بيئة التطوير مؤقتًا قبل نسخة المراجعة، أو خلّي المنافذ قابلة للتغيير من env.

```bash
git status --short --branch
review_dir=$(mktemp -d)
git clone --no-hardlinks --branch build/taxi-weather-v1 . "$review_dir/review"
cd "$review_dir/review"
export COMPOSE_PROJECT_NAME=nyctaxi_review
cp .env.example .env
bash scripts/bootstrap.sh --ci
bash scripts/test.sh unit
bash scripts/smoke.sh
```
قبل النسخ احفظ تغييرات المرحلة بـcommit محلي عشان تدخل مراجعة النسخة النظيفة. استخدم volumes منفصلة مرتبطة باسم المشروع. سجّل النتايج، ثم اقفل نسخة المراجعة بـ`docker compose stop`، وارجع للريبو الأصلي. في README اعرض رسم المعمارية وERD ولقطات Airflow/Metabase وجدول benchmark وربط المصادر. ارفع fixtures اصطناعية صغيرة والأدلة النصية والصور. commit: `docs: validate clean setup and prepare portfolio evidence`.

#### CP-12 · النشر على GitHub

راجع الملفات اللي هترفعها. `git ls-files -- .env` المفروض يرجع فاضي. اتأكد إن كل الشغل committed وإن الشجرة نظيفة، وإن كل صورة ونتيجة ظاهرة في README بمسار نسبي صالح. أول push بعد ما نسخة المراجعة تنجح.

```bash
cd ~/projects/nyc-taxi-weather-warehouse
git status --short --branch
git diff --stat main...build/taxi-weather-v1
git ls-files -- .env
git switch main
git merge --ff-only build/taxi-weather-v1
gh auth status
git remote -v
```
لو لسه مفيش remote وده وقت النشر، نفّذ:
```bash
gh repo create nyc-taxi-weather-warehouse --public --source=. --remote=origin --push
gh run list --branch main --limit 3
```
لو بدأت في Codespaces أو عندك origin فعلي، راجع الرابط والفرع واستخدم `git push -u origin main` للريبو الموجود. استخدم `gh run watch RUN_ID --exit-status` بعد استبدال RUN_ID برقم التشغيل. لو حصل فشل استخدم `gh run view RUN_ID --log-failed` وأصلح السبب وأعد الرفع. بعد CI أخضر:
```bash
git tag -a v1.0.0 -m "NYC taxi and weather warehouse portfolio release"
git push origin v1.0.0
git ls-remote origin refs/heads/main 'refs/tags/v1.0.0^{}'
gh repo view --json url --jq .url
```
**دليل القبول:** رابط عام، SHA المختبَر، run ناجح، tag منشور، وREADME بيتعرض صح. ارجع للشات الرئيسي بتقرير فيه عدد الرحلات المقبولة والمعزولة، نسبة التغطية، نتيجة اختبار إعادة التحميل، أزمنة الاستعلام، وصور اللوحة. اكتب أرقامك المقاسة في الـCV.

### 10 · Fixture صغيرة تتحسب بالقلم

اعمل mini fixture منفصلة عن بيانات الـTLC الحقيقية. فحصها يقبل فترة اختبار محددة بالساعات بدل ما يطبق شرط شهر كامل. اختبر المقارنة على 3 ساعات في **نفس الساعة المحلية ونفس يوم الأسبوع**: 08:00 يوم 8 و15 و22 يناير 2024. ولّد أيضًا ساعات وسطية للتجارب اللي بتحتاج تقويم كامل؛ فلتر فحص المقارنة يقتصر على التلات تواريخ المحددة.

| الساعة بتوقيت نيويورك | طقس ساعة الرحلات | عدد pickups في المنطقة A | مجموع total_amount |
|---|---|---:|---:|
| 8 يناير، 08:00 | 2 mm مطر | 2 | $30 |
| 15 يناير، 08:00 | جافة | 0 | $0 |
| 22 يناير، 08:00 | جافة | 2 | $50 |

**نتيجة A:** 4 رحلات، 80 دولار، ساعة ممطرة وساعتان جافتان. متوسط الممطر 2 رحلة/ساعة، والجاف 1، والفرق النسبي +100%. مجموع المطر عند نقطة الرصد 2 mm. أضف رحلة خامسة صحيحة في B بـ10 دولارات في الساعة الممطرة وصفًا سادسًا وقته مفقود. المتوقع على مستوى ملفات الاختبار: 6 raw، 5 accepted، 1 quarantined، وإجمالي 90 دولار. تغييرات B ما تغيّرش نتيجة A. اختبار مستقل يولّد رحلتين متطابقتين في القيم لكن في صفّين مختلفين ويثبت إن المفتاح يحفظ الاتنين.

### 11 · استعلامات SQL للمراجعة من التيرمنال

افتح psql من Compose باستخدام مستخدم التطوير المحدد في إعداداتك. الأمثلة تفترض أسماء الجداول والأعمدة المتفق عليها فوق.

```sql
SELECT source_month, count(*) AS trips, sum(total_amount) AS signed_total_usd
FROM dwh.fact_trip
GROUP BY source_month ORDER BY source_month;

SELECT source_month, count(*) AS weather_hours,
       count(*) FILTER (WHERE rain_mm IS NULL OR precip_mm IS NULL) AS missing
FROM dwh.fact_weather_hour
GROUP BY source_month ORDER BY source_month;

SELECT h.local_date, h.local_hour, z.zone_name, m.trips, m.weather_class
FROM mart.zone_hour AS m
JOIN dwh.dim_hour AS h USING (hour_start_utc)
JOIN dwh.dim_zone AS z USING (zone_key)
WHERE h.local_date = DATE '2024-01-15' AND h.local_hour = 8
ORDER BY m.trips DESC, z.zone_key;
```

### 12 · التشغيل اليومي وتشخيص الأعطال

| العرض | تبدأ منين؟ | جرّب إيه؟ |
|---|---|---|
| DAG موجودة بس مش بتشتغل | حالة pause، جدول التشغيل، scheduler logs والـpool | شغّل run يدوي بشهر صريح وشوف task state والـdependencies. |
| Spark خلص بـout of memory | input size وshuffle وذاكرة Docker وحجم partition | قلّل التشغيل المتزامن، اقرأ الأعمدة المطلوبة فقط، وتأكد إنك مبتعملش collect لملف كامل. |
| نفس الرحلة اتكررت بعد retry | المصدر الفيزيائي، attempt staging، published build | قارِن PKs وعدد الصفوف قبل وبعد خطوة النشر. |
| اختفى يوم من الطقس أو ساعة اتكررت | التوقيت المطلوب من API، timezone conversion وbounds | اطبع UTC/local قبل وبعد حدود الشهر وDST، وقارنه بـdim_hour. |
| منطقة لونها فاضي | مفاتيح GeoJSON ونوع LocationID ونسخة الحدود | طابق ID واحد يدويًا وافحص رابط الـmap من المتصفح. |
| الـmart أكبر من المتوقع في العد | uniqueness قبل joins وعدد ساعات الـsite | قيّد site، اجمع الرحلات أولًا وراجع counts قبل/بعد كل join. |
| الداشبورد شايفة شهر قديم | ops.published_month ونتيجة آخر gate | شوف أول check فشل واصلح سببه ثم أعد تشغيل الشهر فقط. |

**حالة المشروع بعد كل جلسة:** حدّث docs/PROGRESS.md بسطر فيه CP، اسم الفرع، آخر commit، الأمر اللي جرّبته، الأرقام الفعلية، وأول خطوة بعدها. علّم على كل CP عند تحقق دليل القبول. الحالات المقترحة: مفتوحة، قيد التنفيذ، ناجحة، متوقفة مع سبب.

### 13 · ديمو الإنترفيو ونص الـCV

**ديمو 3 دقائق:** اعرض خريطة شهر يناير، اختار منطقة وافتح مقارنة يوم/ساعة يظهر فيها عدد الساعات الممطرة والجافة. اعرض مسار نفس الشهر في Airflow، وافتح نتيجة المطابقة. أخيرًا شغّل replay للشهر أو اعرض تسجيله، وبيّن ثبات عدد الرحلات والإجمالي. اختم بخطة الاستعلام ووقت التنفيذ قبل وبعد.

**صياغة CV بعد القياس:**
> Built an end-to-end NYC taxi and weather warehouse using Airflow, PySpark, PostgreSQL, and Metabase. Processed [N] accepted trips across [M] months, validated hourly weather coverage, and verified that rerunning a month preserved trip counts and fare totals. Reduced the median runtime of [query] from [A] to [B] on [environment].

استخدم آخر جملة لما القياس يثبت التحسين فعلًا. حط رابط الـtag ولقطة من الخريطة في البورتفوليو.

### أول رسالة في شات التنفيذ

> أنا عمرو. دي خطة مشروع NYC Taxi & Weather Warehouse، وده شات التنفيذ. هنشتغل من التيرمنال زي OrderStream. اقرأ الخطة وdocs/PROGRESS.md لو موجود. ابدأ من أول CP مفتوحة، ولو بداية جديدة ابدأ CP-00 فقط. اديني الأوامر كاملة، اسم التيرمنال، المسار، ومحتوى الملفات المطلوبة في المرحلة. بعد كل مجموعة أوامر قول لي إيه الجزء المهم من المخرجات اللي أبعته. استخدم نفس أسماء الخدمات والجداول والـDAGs في الملف. قبل ما نقفل مرحلة قارن النتايج بدليل القبول وسجّل النتيجة والـcommit. هنرفع على GitHub بعد اختبار النسخة النظيفة، وهرجع للشات الرئيسي بملخص كل مرحلة.

