plugins {
    // Baixa o JDK 25 automaticamente se não estiver instalado
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}

rootProject.name = "kafka-partitioning-lab"

// event-contract: evento, tópicos e as duas estratégias de chave
// load-producer: gerador de carga (CLI)
// consumer: listeners dos dois braços, medição do drain e métricas
include("event-contract", "load-producer", "consumer")
