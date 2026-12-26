<!-- source: 87ff6c08394e -->
# Arquitetura (interativa) {#architecture-interactive}

Explore o broker inteiro em uma única tela interativa. Clique em qualquer caixa para entender o papel de cada componente, clique em **Simular uma publicação** para acompanhar um evento do publicador até os consumidores e alterne para **Cluster Raft** para ver onde a replicação entra no fluxo de escrita.

<div class="arch" id="arch"><noscript>Este diagrama precisa de JavaScript. O mesmo caminho está descrito em <a href="exchanges.html">Exchanges são logs</a> e <a href="queues.html">Filas e agregados</a>.</noscript></div>
<script src="assets/architecture.js"></script>

## O caminho de um evento {#the-path-of-one-event}

1. O **publicador** envia o evento com o identificador do agregado (`order-42`) e, opcionalmente, a versão esperada.
2. O **ator da exchange** — único escritor daquele log — valida a versão esperada e verifica se a publicação é um reenvio duplicado.
3. O evento é anexado ao **log**, amortizado em um único `fsync` por lote. Em um cluster Raft, esse `fsync` ocorre no log do Raft e exige que um quórum de nós possua a entrada; cada nó sincroniza seu próprio log local posteriormente, durante um checkpoint.
4. Somente após essa persistência o publicador recebe a **confirmação**.
5. O **roteador** entrega a cada fila correspondente apenas um ponteiro leve — o offset do evento no log — sem copiar o payload.
6. Cada **fila** entrega o primeiro evento da subfila do agregado. O próximo evento de `order-42` aguarda a confirmação do anterior, enquanto outros agregados continuam fluindo em paralelo. Se o backlog crescer demais, o excedente permanece no log e é trazido de volta à memória conforme a fila esvazia.
7. O **consumidor** recebe o payload, lido diretamente do log da exchange pelo offset.
8. Quando o consumidor confirma o processamento, o **ack** é persistido e o próximo evento do agregado é liberado para entrega.

## Para onde ir agora {#where-to-go-next}

- [Exchanges são logs](exchanges.html) e [Filas e agregados](queues.html) detalham cada metade da arquitetura do broker.
- [Visão geral do cluster](clustering.html) explica o modo com lease no PostgreSQL, Raft e Multi-Raft.
- O [manifesto de arquitetura](https://github.com/VictorCarlquist/GuaraMQ/blob/main/ARCHITECTURE.md) (em inglês) apresenta o design completo, os trade-offs e as limitações conhecidas.
