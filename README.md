# ITDS344-Flood-Risk-Monitoring-System-Project
# Flood Risk Monitoring Pipeline

โปรเจกต์นี้เป็นระบบ Data Pipeline สำหรับรวบรวมและประมวลผลข้อมูลที่เกี่ยวข้องกับความเสี่ยงน้ำท่วม โดยนำข้อมูลจากหลายแหล่งมารวมกัน แปลงข้อมูล และจัดเก็บให้อยู่ในรูปแบบที่สามารถนำไปใช้วิเคราะห์และทำ Dashboard ได้

---

## ภาพรวมระบบ

ระบบนี้ดึงข้อมูลจากแหล่งต่าง ๆ ได้แก่ ข้อมูลสภาพอากาศ ข้อมูลเขื่อน และข้อมูลพื้นที่น้ำท่วม จากนั้นนำมาผ่านกระบวนการ Data Pipeline โดยแบ่งเป็น 3 ชั้นหลัก คือ Bronze, Silver และ Gold เพื่อให้ข้อมูลมีความสะอาด เป็นมาตรฐาน และพร้อมใช้งาน

มีการใช้ Apache Airflow ในการควบคุมลำดับการทำงานของ pipeline และใช้ Kafka สำหรับรับข้อมูลสภาพอากาศแบบ streaming

---

## แหล่งข้อมูล

- TMD API (ข้อมูลสภาพอากาศ)
- RID API (ข้อมูลเขื่อน)
- GISTDA (ข้อมูลน้ำท่วม)

---

## เทคโนโลยีที่ใช้

- Python
- Apache Airflow
- Kafka
- Hive
- PostgreSQL
- Pandas

---

## โครงสร้างโปรเจกต์

dags/                Airflow DAG  
scripts/  
  ├── ingest/        ดึงข้อมูล  
  ├── transform/     แปลงข้อมูล (Bronze → Silver)  
  ├── gold/          สร้างข้อมูลวิเคราะห์ (Silver → Gold)  
  ├── load/          โหลดเข้า database  
  └── utils/         ฟังก์ชันช่วย  
bronze/              ข้อมูลดิบ  
silver/              ข้อมูลที่ clean แล้ว  
gold/                ข้อมูลพร้อมใช้งาน  
audit/               รายงานตรวจสอบข้อมูล  

---

## การทำงานของ Pipeline

1. ดึงข้อมูลจากแหล่งต่าง ๆ  
2. เก็บข้อมูลดิบใน Bronze layer  
3. ทำความสะอาดและจัดรูปแบบข้อมูลใน Silver layer  
4. สร้างตารางวิเคราะห์ใน Gold layer  
5. โหลดข้อมูลไปยัง PostgreSQL  
6. สร้างรายงานตรวจสอบคุณภาพข้อมูล  

---

## การรันระบบ

### ใช้ Docker

docker compose up -d

เข้าใช้งาน Airflow:
http://localhost:3000

---

### รันทีละขั้น (สำหรับทดสอบ)

python scripts/ingest/tmd_api_kafka_producer.py  
python scripts/ingest/tmd_kafka_consumer_to_bronze.py  
python scripts/transform/bronze_to_silver.py  
python scripts/gold/silver_to_gold.py  

---

## Output

- ตารางข้อมูลใน Silver และ Gold  
- รายงาน Data Quality  
- ข้อมูลสำหรับนำไปทำ Dashboard  

---

## หมายเหตุ

- ระบบรองรับทั้งการทำงานแบบ batch และ streaming  
- ใช้ Airflow สำหรับควบคุม workflow  
- ข้อมูลใน Gold layer ถูกออกแบบสำหรับการวิเคราะห์และสร้าง Dashboard  
