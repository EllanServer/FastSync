package com.fastsync;

import io.papermc.paper.plugin.loader.PluginLoader;
import io.papermc.paper.plugin.loader.PluginClasspathBuilder;
import io.papermc.paper.plugin.loader.library.impl.MavenLibraryResolver;
import org.eclipse.aether.artifact.DefaultArtifact;
import org.eclipse.aether.graph.Dependency;
import org.eclipse.aether.repository.RemoteRepository;
import org.jetbrains.annotations.NotNull;

/**
 * Resolves runtime libraries that cannot be declared through plugin.yml's
 * Maven Central-only library section.
 */
public final class FastSyncPluginLoader implements PluginLoader {
    private static final String MAVEN_CENTRAL = "https://repo.maven.apache.org/maven2/";
    private static final String MOMIREALMS_RELEASES = "https://repo.momirealms.net/releases/";

    @Override
    public void classloader(@NotNull PluginClasspathBuilder classpathBuilder) {
        MavenLibraryResolver resolver = new MavenLibraryResolver();
        resolver.addRepository(new RemoteRepository.Builder(
                "central",
                "default",
                MAVEN_CENTRAL
        ).build());
        resolver.addRepository(new RemoteRepository.Builder(
                "momirealms",
                "default",
                MOMIREALMS_RELEASES
        ).build());

        addDependency(resolver, "net.momirealms:sparrow-nbt:0.18.8");
        addDependency(resolver, "net.momirealms:sparrow-yaml:1.0.8");

        classpathBuilder.addLibrary(resolver);
    }

    private static void addDependency(MavenLibraryResolver resolver, String coordinates) {
        resolver.addDependency(new Dependency(new DefaultArtifact(coordinates), null));
    }
}
