# groovy-tools
Groovy tools

## Build

Java 26, Groovy 5.1.0 e Gradle 9.8.0, as mesmas versões do gym-web.

```shell
./gradlew :build
```

O `:` inicial roda só este projeto; os testes do gio ficam no build do groovy-io.

Usa os projetos `gio` e `gio-ast` do repositório groovy-io na pasta ao lado (`../groovy-io`), como nos submódulos do gym-web. Sem essa pasta, usa os publicados no repositório Maven.
