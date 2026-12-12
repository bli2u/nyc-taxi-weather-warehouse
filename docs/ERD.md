# مخطط علاقات مستودع البيانات

التصميم Galaxy Schema: حقيقتا الرحلات والطقس تشتركان في بُعد الساعة. العلاقات في الرسوم التالية مفاتيح أجنبية فعلية من migrations 001–008. تُعرض أهم الأعمدة؛ تعريف SQL هو المرجع الكامل للأنواع والقيود.

## الأبعاد والحقائق

```mermaid
erDiagram
    dim_zone ||--o{ fact_trip : pickup
    dim_zone ||--o{ fact_trip : dropoff
    dim_payment ||--o{ fact_trip : payment
    dim_hour ||--o{ fact_trip : pickup_hour
    dim_hour ||--o{ fact_weather_hour : weather_hour
    dim_weather_site ||--o{ fact_weather_hour : site
    dim_zone {
        integer zone_key PK
        text zone_name
        text borough
        boolean is_mappable
        text lookup_version
    }
    dim_payment {
        integer payment_key PK
        integer payment_code UK
        text payment_name
    }
    dim_hour {
        timestamptz hour_start_utc PK
        date local_date
        smallint local_hour
        smallint iso_weekday
        date month_start_local
        smallint utc_offset_minutes
    }
    dim_weather_site {
        text site_key PK
        text site_name
        numeric requested_latitude
        numeric requested_longitude
        text weather_model
    }
    fact_trip {
        date source_month PK
        text source_hash PK
        integer row_group PK
        integer row_in_group PK
        text build_id
        integer pickup_zone_key FK
        integer dropoff_zone_key FK
        integer payment_key FK
        timestamptz hour_start_utc FK
        timestamptz pickup_utc
        timestamptz dropoff_utc
        bigint duration_seconds
        numeric fare_amount
        numeric total_amount
    }
    fact_weather_hour {
        text site_key PK,FK
        timestamptz hour_start_utc PK,FK
        date source_month
        numeric temperature_c
        numeric rain_mm
        numeric precip_mm
        numeric snow_cm
        text weather_class
        text build_id
    }
```

- حبة الرحلات: صف مصدر واحد، بمفتاح مركب من الشهر وبصمة المصدر وموقع الصف.
- fact_trip مقسمة بالشهر إلى يناير وفبراير ومارس 2024؛ الأقسام ليست حقائق مستقلة.
- حبة الطقس: موقع واحد وساعة UTC واحدة. الموقع الحالي central_park كتقدير موحد للمدينة.
- لا يوجد FK مباشر بين الحقيقتين. ربط التحليل يستخدم الساعة وموقع الطقس المحدد؛ ويُستخدم الشهر لتقييد النطاق.
- جمع المطر بعد ربطه بكل رحلة يضاعف الكمية؛ إجمالي المطر يُحسب من حقيقة الطقس مباشرة.

## التشغيل والنشر والجودة

```mermaid
erDiagram
    pipeline_run ||--o{ quality_result : checks
    pipeline_run ||--o{ published_month : published_run
    pipeline_run {
        uuid run_id PK
        date source_month
        text build_id
        text status
        timestamptz started_at
        timestamptz finished_at
        text error_message
    }
    quality_result {
        uuid run_id PK,FK
        text check_name PK
        boolean passed
        text expected_value
        text actual_value
        timestamptz checked_at
    }
    published_month {
        date source_month PK
        uuid run_id FK
        text trip_build_id
        text weather_build_id
        text trip_source_hash
        text weather_source_hash
        bigint accepted_rows
        bigint quarantined_rows
        numeric signed_total_amount
        timestamptz published_at
    }
```

قيد published_month لا يفرض UNIQUE على run_id؛ الرسم يعكس سماح القيد بأكثر من شهر لنفس run_id، رغم أن التطبيق ينشئ تشغيلًا مستقلًا لكل شهر.

ops.input_file يسجل المصادر بمفتاح مركب (source_kind, source_hash). بصمات published_month تصل إليه منطقيًا، دون FK معلن؛ لذلك لا نرسمها كقيود أجنبية. ops.schema_migration يسجل إصدار كل migration مستقلًا.

## الجداول التحليلية

```mermaid
erDiagram
    dim_hour ||--o{ zone_hour_demand : hour
    dim_zone ||--o{ zone_hour_demand : pickup_zone
    zone_hour_demand {
        date source_month PK
        timestamptz hour_start_utc PK,FK
        integer pickup_zone_key PK,FK
        bigint trip_count
        numeric signed_total_amount
        numeric eligible_fare_sum
        bigint eligible_fare_count
        numeric duration_sum_seconds
        bigint duration_count
    }
```

- zone_hour_demand: شبكة الساعات والمناطق المرسومة، وتشمل ساعات الصفر.
- unmapped_zone_hour: تجميع المناطق غير المرسومة بنفس المفتاح المركب، دون FK معلن في تعريفها الحالي.
- zone_hour_weather: view تربط شبكة المناطق بالطقس واسم المنطقة.
- wet_dry_comparison: view للمقارنة داخل الشهر والمنطقة ويوم الأسبوع والساعة المحلية، مع إظهار مقامي الساعات الممطرة والجافة.
- تُشتق الجداول التحليلية من الحقائق؛ الاشتقاق لا يعني وجود FK بين التجميع وكل صف رحلة.
- تحديث الحقائق والجداول التحليلية وسجل النشر يتم داخل معاملة واحدة.

## المراجع

- [الأبعاد](../sql/migrations/001_dimensions.sql)
- [الحقائق](../sql/migrations/002_facts.sql)
- [التشغيل](../sql/migrations/003_operations.sql)
- [الجداول التحليلية](../sql/migrations/004_marts.sql)
- [مقاييس المتوسطات](../sql/migrations/007_mart_measures.sql)
- [تحديث التجميعات](../sql/migrations/008_aggregate_before_grid.sql)
