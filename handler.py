import logging
from concurrent.futures import ThreadPoolExecutor, wait
from time import sleep
import requests
import json
from sendDB import insert_audit_records

token = None
records = []

# ----------------------------------------
# Token
# ----------------------------------------
def get_token():
    global token
    headers = {"Content-Type": "application/json"}
    body = {
        "login": "-",
        "pass": "-"
    }
    res = requests.post(
        url="https://url-for-token-retrieval",
        json=body,
        headers=headers
    )
    token = res.json()["access_token"]

# ----------------------------------------
# Gera offsets para um lote
# ----------------------------------------
def setOffset(start, workers):
    return [start + (i * 500) for i in range(workers)]

# ----------------------------------------
# Busca dados da API
# ----------------------------------------
def fetch_tables(header, param, body, url):
    global token
    offset = param['offset']
    header = {
        **header,
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }

    while True:
        try:
            res = requests.post(url=url, json=body, headers=header, params=param)
            print(f"Request: POST {url} | Params: {param} | Body: {body}")
            response = json.loads(res.text)

            status = response['status'] if isinstance(response, dict) and 'status' in response else 200

            if status == 401:
                print(f"[OFFSET {offset}] 401 - Token inválido, renovando...")
                get_token()
                header["Authorization"] = f"Bearer {token}"
                continue
            elif status == 400:
                print(f"[OFFSET {offset}] 400 - Parâmetros inválidos")
                return offset, []
            
            elif status == 403:
                print(f"[HTTP 403  {offset}] - Não autorizado. Talvez por bloqueio de ip ou excesso de tentativas.")
                return offset, []
            
            elif status == 200:
                if not response:
                    print(f"[OFFSET {offset}] Nenhum registro encontrado")
                    return offset, []
                else:
                    return offset, response

        except Exception as e:
            print(f"[OFFSET {offset}] Erro: {e}")
            sleep(1)
            continue

# ----------------------------------------
# Configuração dos endpoints
# ----------------------------------------
endpoints_settings = [


      {
     'table': 'your_table',
     'url': 'html-to-data-retrieval',
     'headers': {},
     'params': {
         'offset': 0,
         'limit': 500
     },
     'body': {}
    },



]

# ----------------------------------------
# Execução
# ----------------------------------------
def send(records, table):
    """Function to insert records into database"""
    if records:
        insert_audit_records(records, table=table, schema='your_schema')
        print(f"BATCH INSERTED: {len(records)} registros inseridos no banco.")
        return True
    return False

def run():
    global records
    get_token()

    for obj in endpoints_settings:
        table = obj['table']
        url = obj['url']
        base_header = obj['headers']
        base_param = obj['params']
        body = obj['body']

        count = 0
        while True:
            offsets = setOffset(count, 20)

            with ThreadPoolExecutor(max_workers=20) as executor:
                futures = []
                for off_param in offsets:
                    param_copy = base_param.copy()
                    param_copy['offset'] = off_param
                    futures.append(executor.submit(fetch_tables, base_header, param_copy, body, url))

                # Aguarda todas terminarem
                results = [f.result() for f in futures]

            # Adiciona em ordem e conta registros
            batch_count = 0
            results.sort(key=lambda x: x[0])
            for offset, data in results:
                if data:
                    records.extend(data)
                    batch_count += len(data)

            # Se não veio nada em nenhuma thread, encerra
            if batch_count == 0:
                print("Fim dos dados.")
                break

            if len(records) >= 400000:  # or whatever threshold you want
                send(records.copy(), table)
                records.clear()  # Clear records after insertion to free memory

            # Próximo bloco
            count += 500 * 20

        if records:
            send(records, table)
            logging.info(f"FINAL INSERTION: {len(records)} registros finais inseridos no banco.")
            records.clear()
run()

