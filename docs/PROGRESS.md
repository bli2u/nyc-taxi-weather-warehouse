# Progress

## CP-00 — ناجحة
- تم إنشاء الريبو والفرع `build/taxi-weather-v1`.
- تم حفظ خطة المشروع في `docs/MASTER_PLAN.md`.

## CP-01 — ناجحة
- PostgreSQL 16 يعمل بثلاث قواعد: `warehouse` و`airflow_meta` و`metabase_app`.
- Airflow 3.1.5 يعمل بـLocalExecutor، والـAPI تستجيب بنجاح.
- Spark 3.5.6 وJava 17 يعملان داخل صورة Airflow والـtoolbox.
- Metabase تستجيب بـ`{"status":"ok"}`.
- خدمة الخرائط تقدم GeoJSON مع CORS.
- `infra_smoke` انتهت بـ`run_state=success` و`task_state=success` بعد كتابة صفّين Parquet وقراءتهما من `/lake`.
- مفاتيح JWT مشتركة بين خدمات Airflow، وأسرار التشغيل موجودة في `.env` المستبعد من Git.
- بعد حذف Build Cache كانت المساحة الحرة حوالي 12 GB؛ يجب قياسها مجددًا قبل تحميل بيانات يناير.

## الخطوة التالية
CP-02: تثبيت روابط المصادر، تنزيل مرجع مناطق TLC، ثم قياس حجم ملف يناير قبل التوسع.
