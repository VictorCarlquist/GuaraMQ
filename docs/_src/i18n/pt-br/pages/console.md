<!-- source: 79dd7ef6ba97 -->
# Console web {#web-console}

Acesse `http://localhost:8080/ui` no navegador. O console web já vem embutido no binário do GuaraMQ, funciona da mesma forma em nó único ou em cluster e não exige nenhuma instalação adicional.

![A página de visão geral do console do GuaraMQ](assets/screens/overview.png){ .shot loading=lazy }

## Nada é consumido {#nothing-is-consumed}

Todas as telas do console leem diretamente do log de eventos ou tiram um snapshot não destrutivo da fila. Inspecionar uma mensagem nunca a remove da fila nem a marca como reentregue — diferente do "Get messages" do RabbitMQ, que retira a mensagem do início da fila e a recoloca depois.

> E você pode inspecionar qualquer mensagem pendente da fila, não apenas a mais antiga ;)

## Visão geral {#overview}

A página inicial resume a saúde do broker de relance: totalizadores no topo (mensagens prontas e em andamento, agregados ativos, quarentenas, volume na DLQ e consumidores conectados), dois gráficos dos últimos 10 minutos (com amostras coletadas pelo servidor a cada 5 segundos) e uma tabela com as filas mais movimentadas. A tela se atualiza automaticamente a cada 5 segundos; desmarque a opção no canto superior direito para pausar as atualizações durante uma investigação.

## Exchanges e o navegador de log {#exchanges-and-the-log-browser}

![A lista de exchanges](assets/screens/exchanges.png){ .shot loading=lazy }

A tela de Exchanges lista o total de eventos, a taxa de publicação e o status de integridade de cada exchange. Clique em uma exchange para abrir o **navegador de log**:

![O navegador de log da exchange orders](assets/screens/log-browser.png){ .shot loading=lazy }

- Navegue dos eventos mais recentes para os mais antigos, salte para um offset específico ou busque por data e hora (via busca binária no log).
- Filtre por ID de agregado para reconstruir o histórico completo de uma entidade em ordem de versão.
- Pesquise texto em payloads, headers e IDs de mensagem dentro da janela que você escolher.
- Alterne entre partições quando a exchange for particionada.

Clique em qualquer evento para abrir o painel lateral com payload, headers e metadados completos, incluindo um link compartilhável:

![O painel de detalhes do evento](assets/screens/event.png){ .shot loading=lazy }

## Filas e o inspetor {#queues-and-the-inspector}

![A lista de filas](assets/screens/queues.png){ .shot loading=lazy }

Clique em uma fila para abrir o **inspetor**. A primeira aba lista as subfilas agrupadas por agregado, ordenadas da mais profunda para a mais rasa, destacando imediatamente as chaves quentes:

![Subfilas por agregado da fila billing](assets/screens/queue-subqueues.png){ .shot loading=lazy }

A aba **Messages** lista os eventos pendentes na ordem exata em que serão entregues por agregado, exibindo o estado de cada um (pronto, em andamento, retido por quarentena ou aguardando reentrega):

![Mensagens pendentes em ordem de entrega](assets/screens/queue-messages.png){ .shot loading=lazy }

A aba **In flight** mostra cada entrega ativa com o seu `x-lock-epoch`, o consumidor responsável por ela, há quanto tempo foi despachada e quando o seu lock de entrega expira:

![Entregas em andamento](assets/screens/queue-inflight.png){ .shot loading=lazy }

A aba **DLQ** exibe os eventos em dead letter, o motivo da falha e um botão de redrive por agregado. Na captura abaixo, você vê uma quarentena em ação: depois que um evento de um pedido falhou, os eventos seguintes daquele mesmo pedido ficam aguardando na DLQ com o motivo `preceding_event_dead_lettered`, preservando a ordem enquanto todos os outros pedidos seguem fluindo normalmente (veja [Dead letters e redrive](dead-letters.html)).

![A DLQ da fila fraud-check](assets/screens/queue-dlq.png){ .shot loading=lazy }

As demais abas mostram os consumidores conectados (prefetch, entregas em andamento e estado), as retentativas agendadas e o backlog por exchange junto com a idade do evento pendente mais antigo.

## Grupos de consumidores {#consumer-groups}

A página de grupos de consumidores mostra o lag por partição, qual consumidor detém cada partição e os controles para reposicionar o offset de um grupo ou removê-lo (veja [Streams](streams.html)).

![A página de grupos de consumidores](assets/screens/consumer-groups.png){ .shot loading=lazy }

## Cluster {#cluster}

Em nó único, com lease no PostgreSQL ou em [Raft](raft.html) de grupo único, a página exibe o modo ativo, o nó que está atendendo a requisição, o líder atual e sua época (os seguidores encaminham automaticamente requisições administrativas para o líder). No Raft, a época corresponde ao termo, e a tabela de membros mostra votantes, learners e seus endereços anunciados.

No [Multi-Raft](multi-raft.html), a página detalha essas informações por grupo Raft, mostrando o líder, o termo, os índices do log e aplicados e as réplicas de cada grupo.

## Login {#login}

Quando `--users-file` está habilitado, o console solicita login. Usuários com a tag `monitoring` têm acesso somente leitura; usuários com a tag `administrator` também podem fazer redrive de dead letters, executar purge em filas e reposicionar grupos de consumidores (veja [Segurança](security.html)).

Todos os dados exibidos no console vêm da mesma [API HTTP de administração](admin-api.html) que você pode usar em scripts e automações.
