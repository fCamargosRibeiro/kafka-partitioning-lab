# AGENTS.md

Este projeto usa Spec-Driven Development (SDD): a spec aprovada é a fonte da verdade e nenhum comportamento muda sem ela.

## Antes de começar

Ler, nesta ordem:

1. `CODING_STANDARDS.md`: stack, organização, nomes e boas práticas. Seguir sempre.
2. `specs/<feature>/spec.md` e `specs/<feature>/tasks.md` da feature em andamento.
3. `README.md` e `docs/`, somente quando precisar de mais contexto.

## Fluxo

1. **Spec**: escrever ou atualizar `specs/<feature>/spec.md` com objetivo, regras de negócio, critérios de aceitação, casos de erro e fora de escopo.
2. **Aprovação**: aguardar aprovação humana da spec antes de escrever código.
3. **Tasks**: quebrar em fatias pequenas em `tasks.md`, cada uma ligada a critérios de aceitação.
4. **Implementação**: TDD por task. Teste falhando, menor código que passa, refatorar.
5. **Revisão**: comparar código e testes com a spec e corrigir desvios.
6. **Conclusão**: conferir a seção "Pronto quando".

Se o plugin `mattpocock-skills` estiver disponível, usar a skill de cada etapa (`grill-with-docs`, `to-spec`, `to-tickets`, `tdd`, `code-review`). Sem elas, seguir este fluxo.

## Regras

- Não implementar sem critérios de aceitação claros. Se faltarem, parar e pedir ajuste na spec.
- Implementar só o que a spec pede: sem features extras e sem refatorações fora do escopo.
- Fazer a menor mudança que resolve o problema.
- Não alterar contratos públicos (`api/`) sem atualizar a spec.
- Todo bug corrigido ganha um teste de regressão que falhava antes da correção.
- Não editar a spec para justificar o código. Se houver divergência, apontar.
- Não fazer commit, push ou merge sem autorização explícita.
- Não afirmar que os testes passaram sem executá-los.

## Comandos

```bash
./gradlew check    # roda todos os testes e verificações
./gradlew build    # build completo
```

No Windows, usar `gradlew.bat`.

## Pronto quando

- Todos os critérios de aceitação estão implementados e cobertos por teste.
- `./gradlew check` passa.
- Nada fora da spec foi adicionado.
- A documentação foi atualizada, se a mudança afetar uso, configuração ou arquitetura.
