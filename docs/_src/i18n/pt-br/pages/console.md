<!-- source: b2aa8382b903 -->
# Console web {#web-console}

Abra `http://localhost:8080/ui`. O console vem embutido no binário, funciona em todos os modos (nó único e clusters) e não precisa de mais nada instalado.

![A página de visão geral do console do GuaraMQ](assets/screens/overview.png){ .shot loading=lazy }

## Nada é consumido {#nothing-is-consumed}

Toda visão lê o log ou tira um snapshot de uma fila. Olhar uma mensagem nunca a tira da fila nem a marca como reentregue. (No RabbitMQ, "Get messages" tira a mensagem da cabeça da fila e a coloca de volta.)

> e você pode inspecionar qualquer mensagem da fila, não só a mais antiga ;)

## Visão geral {#overview}

Totais no topo (mensagens prontas e em voo, agregados ativos, quarentenas, DLQ, consumidores), dois gráficos dos últimos 10 minutos (uma amostra a cada 5 s, coletada pelo servidor) e as filas mais movimentadas. Tudo se atualiza a cada 5 segundos; desmarque a caixa no canto superior direito para congelar.

## Exchanges e o navegador de log {#exchanges-and-the-log-browser}

![A lista de exchanges](assets/screens/exchanges.png){ .shot loading=lazy }

A lista mostra os eventos, a taxa de publicação e a integridade de cada exchange. Clique numa para abrir o **navegador de log**:

![O navegador de log da exchange orders](assets/screens/log-browser.png){ .shot loading=lazy }

- Navegue dos mais novos para os mais antigos, a partir de um offset ou de uma data e hora (busca binária no log).
- Filtre por agregado para reconstruir o histórico dele em ordem de versão.
- Busque texto nos payloads, headers e ids, dentro de uma janela que você escolhe.
- Escolha a partição, nas exchanges particionadas.

Clique num evento para ver tudo sobre ele, com um link que você pode compartilhar:

![O painel de detalhes do evento](assets/screens/event.png){ .shot loading=lazy }

## Filas e o inspetor {#queues-and-the-inspector}

![A lista de filas](assets/screens/queues.png){ .shot loading=lazy }

Clique numa fila para abrir o **inspetor**. A primeira aba mostra as subfilas por agregado, das mais profundas para as mais rasas: as chaves quentes.

![Subfilas por agregado da fila billing](assets/screens/queue-subqueues.png){ .shot loading=lazy }

**Messages** lista os eventos pendentes na ordem exata em que serão entregues, por agregado, com o estado de cada um (pronto, em voo, parado atrás de uma quarentena, reentrega):

![Mensagens pendentes em ordem de entrega](assets/screens/queue-messages.png){ .shot loading=lazy }

**In flight** mostra cada entrega com o seu `x-lock-epoch`, o consumidor que a segura, há quanto tempo foi enviada e quando a sua trava expira:

![Entregas em voo](assets/screens/queue-inflight.png){ .shot loading=lazy }

**DLQ** mostra as dead letters com o motivo e um botão de redrive por agregado. Aqui você vê uma quarentena em ação: depois que um evento de um pedido falhou, os eventos seguintes daquele pedido esperam na DLQ como `preceding_event_dead_lettered`, em ordem, enquanto todos os outros pedidos continuam fluindo (veja [Dead letters e redrive](dead-letters.html)).

![A DLQ da fila fraud-check](assets/screens/queue-dlq.png){ .shot loading=lazy }

As outras abas mostram os consumidores (prefetch, em voo, estado), as novas tentativas e o backlog por exchange com a idade do evento pendente mais antigo.

## Grupos de consumidores {#consumer-groups}

Lag por partição, quem é dono de cada partição e botões para mover a posição de um grupo ou apagá-lo (veja [Streams](streams.html)).

![A página de grupos de consumidores](assets/screens/consumer-groups.png){ .shot loading=lazy }

## Cluster {#cluster}

Em nó único, com lease do PostgreSQL ou em [Raft](raft.html), a página mostra o modo, o nó que atende a requisição, o líder e sua época. Os seguidores encaminham as requisições de administração para o líder. No Raft, a época é o termo, e a tabela de membros mostra os votantes, os learners e seus endereços.

No [Multi-Raft](multi-raft.html), a página mostra o líder, o termo, os índices do log e aplicados e as réplicas de cada grupo.

## Login {#login}

Com `--users-file`, o console pede login. Usuários `monitoring` podem olhar; usuários `administrator` também podem fazer redrive, purge e mover grupos de consumidores (veja [Segurança](security.html)).

Os dados vêm da mesma [API HTTP de administração](admin-api.html) que você pode usar em scripts.
