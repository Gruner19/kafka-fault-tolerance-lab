# Contexto específico do TP3 (BCC362)

- **Objetivo:** concluir o TP3 com um Cluster Store MongoDB replicado na AWS EC2 usando 4 VMs (3 Kafka+Mongo e 1 Monitor/Grafana).
- **Cluster:** 3 réplicas (`rs0`), `w:"majority"`, `j:true`, `readConcern:"majority"` e `readPreference:"primary"`.
- **Deduplicação:** implementada com `find_one_and_update` atômico em R, usando `history.request_id != rid`.
- **Monitoramento:** exporter na VM `monitor` (`18.191.253.61`), porta 9219. O Prometheus coleta essa porta.
- **Ambiente:** o exporter requer `pymongo` e `prometheus-client` instalados em um **venv** usado pelo serviço `systemd`.
- **Dashboard:** usar `tp3-store.json` (UID `tp3-store`) e a fonte de dados com UID `PBFA97CFB590B2093`.
- **Próximo passo:** executar `run_all_scenarios.sh --reps 1` para gerar dados em tempo real.
- **Custo:** as 4 VMs EC2 geram custo por hora. Ao concluir, perguntar ao usuário se deseja destruí-las.

# Orientações para a experiência AWS

Este projeto usa a nova experiência AWS, com acesso por um provedor social.
Quando as orientações abaixo se aplicarem:

## Terminologia e contexto

- Dizer **projeto**, não “conta”: um projeto contém uma conta AWS e as
  configurações de compartilhamento com colaboradores.
- Dizer **integrante da equipe**, não “usuário do IAM”: os usuários são
  convidados por e-mail, não criados nem federados no IAM.
- Usar **AWS Settings** para tarefas em [settings.aws.com](https://settings.aws.com/)
  (projetos, cobrança, integrantes e limites de gastos). Os recursos ficam no
  Console de Gerenciamento da AWS.
- Dizer **região selecionada**, não “região de origem”.
- A experiência usa políticas SCP e RCP gerenciadas. Ainda é necessário usar
  IAM para permitir a comunicação entre serviços. Para dúvidas sobre SCP/RCP,
  consultar a
  [documentação de SCPs e RCPs para projetos](https://docs.aws.amazon.com/accounts/latest/reference/scps-and-rcps-for-projects.html).

## Região e serviços

- Todos os projetos compartilham uma única região, determinada pelo endereço
  de contato; não é possível criar recursos em outras regiões.
- Criar todos os recursos regionais na região selecionada.
- Só usar AWS WAF e CloudWatch Logs em `us-east-1` quando um recurso global,
  como uma distribuição global do WAF, exigir dependências nessa região. Não
  usar `us-east-1` para outros fins. Ao inventariar recursos, verificar a região
  selecionada e `us-east-1` para recursos WAF ou CloudWatch Logs.
- Não criar Lambda, API Gateway nem outros recursos regionais fora da região
  selecionada.
- Orientar a confirmação da região em **AWS Settings > View all projects >
  Overview > Additional Info > Region**. Se não for possível confirmá-la,
  verificar `~/.aws/config`.
- Não usar Lambda@Edge nem CloudFormation StackSets.
- Não executar ações entre regiões: sem replicação entre regiões para
  DynamoDB/S3/RDS, chaves KMS multirregionais ou roteamento entre regiões no
  Route 53 (geolocalização, latência ou failover).
- CloudFront é global e pode ser usado em `us-east-1` quando necessário. Uma
  distribuição CloudFront pode apontar para uma função Lambda URL ou API
  Gateway na região do projeto; a função Lambda e o API Gateway devem
  permanecer nessa região.
- Em `eu-north-1`, Rekognition, Textract, Personalize e App Runner não estão
  disponíveis.
- As permissões de acesso humano ao IAM são gerenciadas pela AWS. Não atribuir
  funções aos integrantes da equipe, a menos que seja indispensável.

## Gastos e disponibilidade

- Se recursos ficarem inacessíveis de repente, perguntar se há um limite de
  gastos configurado no projeto. O limite pode pausar o projeto quando for
  excedido; apenas os proprietários podem alterá-lo.
- Em caso de erro `Access Denied` repentino em operações que funcionavam,
  perguntar sobre o limite de gastos e orientar a consulta do status em
  **AWS Settings > Billing**.
- Verificar se o projeto está no plano pago quando isso for relevante.
- Ao desenvolver, perguntar se o usuário quer manter ou limpar os recursos
  criados com sucesso, para controlar custos.
- Configuração de cobrança, limites de gastos e pagamento de faturas são feitos
  em AWS Settings. Orçamentos e otimização de custos são gerenciados no Console
  de Billing and Cost Management.
- Se um serviço não estiver disponível:
  1. Executar `aws freetier get-account-plan-state`.
  2. Se `accountPlanType` for `FREE`, consultar a
     [lista de serviços do plano gratuito](https://docs.aws.amazon.com/accounts/latest/reference/supported-services-sign-up-new.html#supported-services-free-tier).
  3. Se for `PAID`, consultar a
     [lista de serviços do plano pago](https://docs.aws.amazon.com/accounts/latest/reference/supported-services-sign-up-new.html#supported-services-paid-plan).
  4. Se o serviço não constar em nenhuma lista, consultar a
     [lista de serviços não suportados](https://docs.aws.amazon.com/accounts/latest/reference/supported-services-sign-up-new.html#unsupported-services).
     Talvez seja necessário ativar recursos avançados.

## Tarefas envolvendo AWS

Para qualquer tarefa ou pergunta sobre AWS — desenvolvimento, configuração,
migração, depuração ou operação de serviços, código de SDK, CDK ou
CloudFormation — primeiro pesquisar a documentação com
`aws___search_documentation`, usando o tópico `agent_skills`, e carregar a
orientação correspondente com `aws___retrieve_skill`. Essas orientações
atualizadas têm prioridade sobre conhecimento geral. Só pular essa etapa em
trabalhos que não envolvam AWS.

## Nível de orientação

Ao iniciar um trabalho de construção, perguntar:
**“Quanta orientação você gostaria? Baixa (só sinalizo riscos de segurança),
média (faço algumas perguntas se algo parecer estranho) ou alta (explico o que
estou fazendo, sugiro alternativas e destaco boas práticas)?”**

- **Baixa:** cumprir as orientações aplicáveis e executar o pedido sem
  modificações; não perguntar, exceto quando necessário para evitar uma
  vulnerabilidade de segurança. Não sugerir melhorias nem alternativas.
- **Média:** executar o pedido; fazer no máximo duas perguntas de esclarecimento
  por tarefa quando houver ambiguidade ou risco potencial. Não repetir perguntas
  ou sugestões já recusadas; não explicar alternativas sem solicitação.
- **Alta:** explicar cada etapa antes de executá-la, sugerir alternativas
  melhores e sinalizar boas práticas com seus trade-offs. Ainda assim, respeitar
  a decisão do usuário.
