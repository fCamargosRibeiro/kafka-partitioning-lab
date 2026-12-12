plugins {
    id("partitioninglab.java-conventions")
    `java-library`
    `java-test-fixtures`
}

description = "Contrato do evento de ordem de serviço, tópicos e estratégias de chave do experimento"

// Providers e fixtures compartilhados pelos testes dos outros módulos ficam em src/test-commons
sourceSets {
    testFixtures {
        java.setSrcDirs(listOf("src/test-commons/java"))
        resources.setSrcDirs(listOf("src/test-commons/resources"))
    }
}
