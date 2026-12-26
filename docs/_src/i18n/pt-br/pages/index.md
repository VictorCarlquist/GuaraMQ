<!-- source: 081849d709f3 -->
<div class="hero"><img src="assets/logo-full.png" alt="Logo do GuaraMQ"><div>
<h1>Documentação do GuaraMQ</h1>
<p class="lead">Um broker de mensagens voltado para Event Sourcing, compatível com <strong>Pika (AMQP 0-9-1)</strong> e <strong>AMQP 1.0</strong>.</p>
</div></div>

O GuaraMQ reúne o modelo familiar de mensageria do RabbitMQ com o armazenamento em log do Kafka. Cada exchange grava os eventos em um log *append-only*, enquanto as filas guardam apenas ponteiros leves (offsets) para esse log.

> Ou seja: rotear um evento para dez filas não duplica o payload dez vezes em disco.

Ele também gerencia **agregados** automaticamente: eventos do mesmo agregado (como um pedido, uma conta ou um usuário) são entregues estritamente em ordem, um de cada vez, enquanto agregados diferentes são processados em paralelo por quantos consumidores você precisar.

## Por que escolher o GuaraMQ {#why-guaramq}

- **Seu cliente RabbitMQ já funciona.** Pika, qualquer cliente AMQP 0-9-1 e clientes AMQP 1.0 se conectam na mesma porta.
- **Toda exchange é um log durável.** Faça replay do histórico para uma fila nova, inspecione eventos antigos ou leia a exchange diretamente como um stream no estilo Kafka.
- **Ordem garantida por agregado, paralelismo total entre agregados.** Chega de limitar uma fila a um único consumidor só para não quebrar a ordem das mensagens.
- **Controle de concorrência otimista nativo.** Publique com `x-expected-version` e o broker recusa escritas desatualizadas antes mesmo de gravá-las no log.
- **Processamento *exactly-once* quando necessário.** Transações AMQP tornam o ciclo consumir → processar → publicar totalmente atômico.
- **Simples no desenvolvimento, robusto em produção.** Rode um único binário no seu computador ou suba um cluster Raft / Multi-Raft com 3 a 5 nós.

## Por onde começar {#where-to-start}

<div class="cards">
<a class="card" href="install.html"><strong>Instalação</strong><span>Compile do código-fonte, rode com Docker e confira as portas padrão.</span></a>
<a class="card" href="tutorial.html"><strong>Tutorial</strong><span>Publique e consuma seus primeiros eventos com Python.</span></a>
<a class="card" href="exchanges.html"><strong>Conceitos</strong><span>Entenda exchanges como logs e filas como ponteiros organizados por agregado.</span></a>
<a class="card" href="streams.html"><strong>Streams</strong><span>Leia exchanges com grupos de consumidores gerenciados pelo servidor.</span></a>
<a class="card" href="clustering.html"><strong>Cluster</strong><span>Alta disponibilidade com lease no PostgreSQL, Raft e Multi-Raft.</span></a>
<a class="card" href="arguments.html"><strong>Referência</strong><span>Referência completa de argumentos AMQP, headers e endpoints HTTP.</span></a>
</div>

## A versão em 30 segundos {#the-30-second-version}

<div class="arch" id="flow30"><noscript>Esta animação precisa de JavaScript. Em resumo: a exchange grava cada evento uma única vez no seu log, as filas guardam apenas offsets agrupados por agregado e os consumidores escalam conforme o número de agregados ativos.</noscript></div>
<script src="assets/flow.js"></script>

Quando um publicador envia um evento, a exchange grava os dados no log, garante a persistência em disco com `fsync` e só então confirma a publicação. As filas armazenam apenas o offset do evento, sem copiar o payload; na hora da entrega, o GuaraMQ lê o conteúdo diretamente do arquivo de log. É por isso que um evento roteado para dez filas ocupa espaço uma única vez.

**Portas padrão:** **5672** para AMQP (0-9-1 e 1.0), **8080** para a API de administração, console web, scaler HTTP do KEDA e métricas do Prometheus, e **9090** para o KEDA External Scaler (gRPC).
