<!-- source: f3561b66523f -->
<div class="hero"><img src="assets/logo-full.png" alt="Logo do GuaraMQ"><div>
<h1>Documentação do GuaraMQ</h1>
<p class="lead">Um broker de mensagens focado em Event Sourcing, compatível com <strong>Pika (AMQP 0-9-1)</strong> e <strong>AMQP 1.0</strong>.</p>
</div></div>

O GuaraMQ é inspirado no RabbitMQ e no Kafka. As exchanges guardam cada mensagem como um log, e as filas são ponteiros para os dados guardados na exchange.

> sim, os dados não são duplicados em cada fila como num fanout ;)

Ele também gerencia agregados para você: eventos do mesmo agregado (um pedido, uma conta, um usuário) são entregues em ordem, um de cada vez, enquanto agregados diferentes são processados em paralelo por quantos consumidores você quiser.

## Por que o GuaraMQ {#why-guaramq}

- **O seu cliente RabbitMQ já funciona.** Pika, qualquer cliente AMQP 0-9-1 e clientes AMQP 1.0 se conectam na mesma porta.
- **Toda exchange é um log.** Faça replay do histórico numa fila nova, navegue por eventos antigos, leia a exchange como um stream, como no Kafka.
- **Ordem por agregado, paralelismo entre agregados.** Chega de "um consumidor por fila para a ordem não quebrar".
- **Versionamento otimista embutido.** Publique com `x-expected-version` e o broker recusa uma escrita desatualizada.
- **Processamento exactly-once quando você precisa.** Transações AMQP tornam consumir → processar → publicar atômico.
- **Roda sozinho ou em cluster.** Um único binário no seu notebook, ou Raft / Multi-Raft com 3 a 5 nós.

## Por onde começar {#where-to-start}

<div class="cards">
<a class="card" href="install.html"><strong>Instalação</strong><span>Compile, rode, abra as portas.</span></a>
<a class="card" href="tutorial.html"><strong>Tutorial</strong><span>Publique e consuma os seus primeiros eventos com Python.</span></a>
<a class="card" href="exchanges.html"><strong>Conceitos</strong><span>Exchanges como logs, filas como ponteiros, agregados.</span></a>
<a class="card" href="streams.html"><strong>Streams</strong><span>Grupos de consumidores com offsets guardados pelo servidor.</span></a>
<a class="card" href="clustering.html"><strong>Cluster</strong><span>Lease no PostgreSQL, Raft e Multi-Raft.</span></a>
<a class="card" href="arguments.html"><strong>Referência</strong><span>Todos os argumentos, headers e endpoints.</span></a>
</div>

## A versão de 30 segundos {#the-30-second-version}

<div class="arch" id="flow30"><noscript>Esta animação precisa de JavaScript. Em resumo: a exchange grava cada evento uma vez no seu log, as filas guardam só offsets agrupados por agregado, e os consumidores escalam com o número de agregados ativos.</noscript></div>
<script src="assets/flow.js"></script>

O publicador envia o evento para a exchange, que o grava no log (com fsync) e só então confirma. As filas guardam só o offset do evento no log; na hora da entrega, o evento é lido direto do arquivo. É por isso que uma mensagem roteada para 10 filas ocupa espaço uma vez só.

Portas: **5672** AMQP, **8080** admin, console web, KEDA e Prometheus, **9090** KEDA External Scaler (gRPC).
