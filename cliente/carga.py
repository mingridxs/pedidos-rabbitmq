"""
Script de carga: envia N pedidos para a API e mede o resultado.

Mostra: quantos foram aceitos, quanto tempo levou para enviar e, se o serviço de
notificação estiver no ar, quantos terminaram, em quanto tempo e quantos pedidos
cada worker processou (divisão de carga).

Só usa a biblioteca padrão do Python (não precisa instalar nada).

Uso:
    python cliente/carga.py 50                    # 50 pedidos
    python cliente/carga.py 100 --paralelo 20     # 20 envios simultâneos
    python cliente/carga.py 30 --sem-status       # só envia, não espera o resultado
    python cliente/carga.py 10 --api http://localhost:8000 --notif http://localhost:8001
"""

import argparse
import json
import time
import urllib.error
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

ITENS = ["Pizza", "Hamburguer", "Refrigerante", "Salada", "Sorvete"]


def requisicao(url, dados=None, timeout=10):
    """Faz GET (ou POST se houver dados). Devolve (codigo_http, json_ou_None)."""
    corpo = json.dumps(dados).encode("utf-8") if dados is not None else None
    req = urllib.request.Request(url, data=corpo, method="POST" if corpo else "GET",
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read().decode("utf-8") or "null")
    except urllib.error.HTTPError as e:
        return e.code, None
    except (urllib.error.URLError, OSError, ValueError):
        return 0, None


def enviar(args_i):
    api, i = args_i
    dados = {"cliente": f"Carga {i + 1}", "item": ITENS[i % len(ITENS)], "quantidade": (i % 3) + 1}
    inicio = time.time()
    codigo, resp = requisicao(api + "/pedidos", dados)
    return codigo, (resp or {}).get("pedido", {}).get("id"), time.time() - inicio


def main():
    ap = argparse.ArgumentParser(description="Teste de carga do sistema de pedidos")
    ap.add_argument("n", type=int, help="quantidade de pedidos")
    ap.add_argument("--api", default="http://localhost:8000")
    ap.add_argument("--notif", default="http://localhost:8001")
    ap.add_argument("--paralelo", type=int, default=10, help="envios simultâneos (padrão 10)")
    ap.add_argument("--timeout", type=int, default=120, help="segundos esperando os pedidos terminarem")
    ap.add_argument("--sem-status", action="store_true", help="não consulta o serviço de notificação")
    args = ap.parse_args()
    api, notif = args.api.rstrip("/"), args.notif.rstrip("/")

    # ---- 1) envio ----
    print(f"Enviando {args.n} pedidos para {api} ({args.paralelo} simultâneos)...")
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=args.paralelo) as pool:
        resultados = list(pool.map(enviar, [(api, i) for i in range(args.n)]))
    dur_envio = time.time() - t0

    codigos = Counter(c for c, _, _ in resultados)
    ids = [pid for c, pid, _ in resultados if c == 202 and pid]
    lat = sorted(d for _, _, d in resultados)
    print(f"\n== Envio ==")
    print(f"aceitos (202):   {len(ids)} de {args.n}")
    outros = {c: n for c, n in codigos.items() if c != 202}
    if outros:
        print(f"outras respostas: {outros}   (0 = API inacessível, 503 = RabbitMQ fora do ar)")
    print(f"tempo total:     {dur_envio:.2f} s  ({args.n / dur_envio:.1f} pedidos/s)")
    if lat:
        print(f"latência da API: média {sum(lat) / len(lat) * 1000:.0f} ms, "
              f"máx {lat[-1] * 1000:.0f} ms")
    if not ids:
        print("\nNenhum pedido aceito. Confira se o 'docker compose up' está rodando.")
        return
    if args.sem_status:
        return

    # ---- 2) espera o processamento (via serviço de notificação) ----
    codigo, _ = requisicao(f"{notif}/pedidos/{ids[0]}")
    if codigo == 0:
        print(f"\nServiço de notificação ({notif}) inacessível: não dá para acompanhar o resultado.")
        print("Veja o resultado nos logs dos workers e no painel do RabbitMQ (http://localhost:15672).")
        return

    print(f"\nAguardando o processamento (até {args.timeout} s)...")
    finais = {}      # id -> {"status":..., "worker":...}
    t1 = time.time()
    while time.time() - t1 < args.timeout and len(finais) < len(ids):
        for pid in ids:
            if pid in finais:
                continue
            c, j = requisicao(f"{notif}/pedidos/{pid}")
            if c == 200 and j and str(j.get("status", "")).lower() in ("concluido", "falhou"):
                finais[pid] = {"status": j["status"].lower(), "worker": j.get("worker", "?")}
        feitos = len(finais)
        print(f"\r  {feitos}/{len(ids)} finalizados", end="", flush=True)
        if feitos < len(ids):
            time.sleep(1)
    print()
    dur_total = time.time() - t0

    # ---- 3) resumo ----
    status = Counter(v["status"] for v in finais.values())
    por_worker = Counter(v["worker"] for v in finais.values() if v["status"] == "concluido")
    print(f"\n== Resultado ==")
    print(f"concluídos: {status.get('concluido', 0)}   falharam: {status.get('falhou', 0)}   "
          f"sem resposta ainda: {len(ids) - len(finais)}")
    print(f"tempo do primeiro envio até o último resultado: {dur_total:.1f} s")
    if por_worker:
        print("pedidos concluídos por worker:")
        for w, n in sorted(por_worker.items()):
            print(f"  {w:<10} {n:>4}  {'#' * n if n <= 60 else ''}")
    if len(finais) < len(ids):
        print("\nAlguns pedidos não terminaram no prazo. Se você derrubou workers de propósito, é esperado;")
        print("caso contrário, aumente --timeout ou confira os logs (docker compose logs worker).")


if __name__ == "__main__":
    main()
