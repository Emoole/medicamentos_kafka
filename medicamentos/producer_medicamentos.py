import time, json, csv, random
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

registros = []
with open('medicamentos.csv', 'r', encoding='utf-8') as f:
    reader = csv.DictReader(f)
    for row in reader:
        registros.append(dict(row))

while True:
    registro = random.choice(registros)
    mensaje = {
        "producto": registro.get("producto", ""),
        "titular": registro.get("titular", ""),
        "estadocum": registro.get("estadocum", ""),
        "viaadministracion": registro.get("viaadministracion", ""),
        "formafarmaceutica": registro.get("formafarmaceutica", ""),
        "principioactivo": registro.get("principioactivo", ""),
        "modalidad": registro.get("modalidad", ""),
        "timestamp": int(time.time())
    }
    
    producer.send('medicamentos_stream', value=mensaje)
    print(f"Enviado: {mensaje['producto']} | {mensaje['estadocum']}")
    time.sleep(1)