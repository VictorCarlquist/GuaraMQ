<!-- source: 84f65363f698 -->
# Arquitetura (interativa) {#architecture-interactive}

O broker inteiro em uma tela. Clique em qualquer caixa para ler sobre ela, aperte **Ver uma publicação** para seguir um evento do publicador até os consumidores, e mude para **Cluster Raft** para ver onde a replicação entra.

<div class="arch" id="arch"><noscript>Este diagrama precisa de JavaScript. O mesmo caminho está descrito em <a href="exchanges.html">Exchanges são logs</a> e <a href="queues.html">Filas e agregados</a>.</noscript></div>
<script src="assets/architecture.js"></script>

## O caminho de um evento {#the-path-of-one-event}

1. O **publicador** envia o evento com o seu agregado (`order-42`) e, se quiser, a versão que ele espera.
2. O **ator da exchange**, o único escritor daquele log, confere a versão e se isto é um reenvio.
3. O evento é anexado ao **log**, com um `fsync` por lote. Num cluster Raft, esse `fsync` acontece no log do Raft, e um quórum de nós precisa ter a entrada; cada nó sincroniza o próprio log depois, num checkpoint.
4. Só agora o publicador recebe a **confirmação**.
5. O **roteador** dá a cada fila que combina um ponteiro, o offset do evento. Sem cópias.
6. Cada **fila** entrega a cabeça da subfila do agregado. O próximo evento de `order-42` espera; os outros agregados continuam fluindo. Um backlog longo fica no log e é lido de volta à medida que a fila esvazia.
7. O **consumidor** recebe o payload, lido do log pelo offset.
8. O **ack** é persistido e o próximo evento do agregado é liberado.

## Para onde ir agora {#where-to-go-next}

- [Exchanges são logs](exchanges.html) e [Filas e agregados](queues.html) explicam cada metade em detalhes.
- [Visão geral do cluster](clustering.html) cobre o lease no PostgreSQL, Raft e Multi-Raft.
- O [manifesto de arquitetura](https://github.com/VictorCarlquist/GuaraMQ/blob/main/ARCHITECTURE.md) (em inglês) tem o design completo, os trade-offs e as limitações conhecidas.
