import org.springframework.boot.gradle.plugin.SpringBootPlugin

plugins {
    id("partitioninglab.java-conventions")
    `java-library`
    `java-test-fixtures`
    // Só para as versões das dependências de teste virem do BOM do Spring Boot, como nos outros módulos
    id("io.spring.dependency-management")
}

description = "Contrato do evento de ordem de serviço, tópicos e estratégias de chave do experimento"

dependencyManagement {
    imports {
        mavenBom(SpringBootPlugin.BOM_COORDINATES)
    }
}

// Providers e fixtures compartilhados pelos testes dos outros módulos ficam em src/test-commons
sourceSets {
    testFixtures {
        java.setSrcDirs(listOf("src/test-commons/java"))
        resources.setSrcDirs(listOf("src/test-commons/resources"))
    }
}

dependencies {
    // Unitários: só JUnit e AssertJ, sem Spring
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation("org.assertj:assertj-core")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
