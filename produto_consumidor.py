import threading # permite rodar várias tarefas ao mesmo tempo (produtores e consumidores)
import time # usado para dar pausas e simular tempo de produção/consumo
import random # gera tempo aleatório
from collections import deque # é uma fila (estrutura FIFO) usada como o buffer

TAMANHO_BUFFER = 5
NUM_PRODUTORES = 2
NUM_CONSUMIDORES = 3
TOTAL_ITENS = 20

buffer = deque(maxlen=TAMANHO_BUFFER) # fila onde os itens são armazenados
espacos_vazios = threading.Semaphore(TAMANHO_BUFFER) # semáforo que controla quantos espaços livres ainda há no buffer
itens_disponiveis = threading.Semaphore(0) # semáforo que indica quantos itens existem prontos para consumir
trava_buffer = threading.Lock() # garante que somente um processo (produtor ou consumidor) altere o buffer de cada vez

itens_produzidos = 0 # conta quantos itens foram criados no total
trava_producao = threading.Lock() # evita que dois produtores aumentem esse número ao mesmo tempo

# o produtor trava o contador de produção:
    # se já produziu tudo (20 itens), ele para (BREAK)
    # caso contrário, aumenta o contador e gera um novo item numerado
def produtor(id):
    global itens_produzidos
    while True:
        with trava_producao:
            if itens_produzidos >= TOTAL_ITENS:
                break
            itens_produzidos += 1
            item = itens_produzidos

        time.sleep(random.random() * 0.4 + 0.1)

        espacos_vazios.acquire()

        with trava_buffer:
            buffer.append(item)
            print(f"🟩 Produtor {id} produziu o item {item} (buffer: {len(buffer)}/{TAMANHO_BUFFER})")

        itens_disponiveis.release()

    print(f"✅ Produtor {id} terminou sua produção.")


def consumidor(id):
    while True:
        with trava_producao:
            terminou = (itens_produzidos >= TOTAL_ITENS) # verifica se já foram produzidos todos os itens

        if terminou and len(buffer) == 0: # se a produção acabou e o buffer está vazio, ele encerra o trabalho
            break

        adquirido = itens_disponiveis.acquire(timeout=0.2) # tenta pegar um item disponível por até 0.2 segundos
        if not adquirido:
            continue

        with trava_buffer: 
            item = buffer.popleft() # pega o primeiro item do buffer
            print(f"🟦 Consumidor {id} consumiu o item {item} (buffer: {len(buffer)}/{TAMANHO_BUFFER})")

        espacos_vazios.release() # há um espaço vazio disponível no buffer

        time.sleep(random.random() * 0.5 + 0.1) # simula o tempo que o consumidor leva para usar o item


    print(f"🛑 Consumidor {id} terminou seu trabalho.")


def main():
    print("Iniciando o problema produtor-consumidor...\n")

    # cria as threads dos produtores e consumidores.
    produtores = [threading.Thread(target=produtor, args=(i+1,)) for i in range(NUM_PRODUTORES)]
    consumidores = [threading.Thread(target=consumidor, args=(i+1,)) for i in range(NUM_CONSUMIDORES)]

    # inicia todas as threads
    for t in produtores + consumidores:
        t.start()
    # espera todas terminarem antes de continuar (sincroniza o fim da execução)
    for t in produtores + consumidores:
        t.join()

    print("\nExecução finalizada!")
    print(f"Total de itens produzidos: {itens_produzidos}")
    print(f"Itens restantes no buffer: {len(buffer)}")

if __name__ == "__main__":
    main()