package org.icij.extract.document;

import org.apache.commons.compress.compressors.gzip.GzipUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.mime.MediaType;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.parser.pkg.CompressorParser;

import java.lang.module.ModuleDescriptor.Version;
import java.util.Set;

/**
 * The major Tika 3.3.0 compatibility issue comes from the alternate naming of decompressed embedded documents.
 * <p>
 * When a compressed file (gz, bz2, xz...) does not carry its own file name in its header, Tika derives the name of
 * the decompressed entry from the compressed file's name. Up to Tika 3.3.0 that name kept the compressed file's
 * folders ("level1/level2.tgz" gave "level1/level2.tar"). Since Tika 3.4.0 it keeps only the file name
 * ("level2.tar").
 * <p>
 * Another slight difference comes from a missing dot in the suffix to strip in versions up to 3.3.0, see TIKA-4705
 */
final class Tika330Compatibility implements TikaCompatibility {
    private static final Version LAST_LEGACY_VERSION = Version.parse("3.3.0");
    private static final Set<MediaType> COMPRESSED_TYPES = new CompressorParser().getSupportedTypes(new ParseContext());

    @Override
    public Version lastLegacyVersion() {
        return LAST_LEGACY_VERSION;
    }

    // A name read from the gzip header also fills INTERNAL_PATH, a name Tika derived from the parent does not.
    // Only the derived one changed in Tika 3.4.0.
    @Override
    public boolean appliesTo(final EmbeddedTikaDocument embed) {
        if (!isCompressed(embed.getParent().getMetadata())) {
            return false;
        }
        final boolean hasNameFromHeader = embed.getMetadata().get(TikaCoreProperties.INTERNAL_PATH) != null;
        return !hasNameFromHeader;
    }

    @Override
    public String resourceName(final EmbeddedTikaDocument embed, final String currentName) {
        return legacyNameOrDefault(parentNameAsIndexed(embed.getParent()), currentName);
    }

    // Tika 3.3.0 derived the name from the parent's name as it computed it then. When the parent is itself a
    // decompressed entry, its current name may have lost its folders too ("dir/x.txt.gz" became "x.txt.gz"), so
    // the parent's name must be taken as indexed, not as the current Tika gives it.
    private static String parentNameAsIndexed(final TikaDocument parent) {
        if (parent instanceof EmbeddedTikaDocument embeddedParent) {
            return TikaRetroCompatibility.resourceNameAsIndexed(embeddedParent);
        }
        return parent.getMetadata().get(TikaCoreProperties.RESOURCE_NAME_KEY);
    }

    private static boolean isCompressed(final Metadata metadata) {
        final MediaType type = MediaType.parse(metadata.get(Metadata.CONTENT_TYPE));
        return type != null && COMPRESSED_TYPES.contains(type.getBaseType());
    }

    private static String legacyNameOrDefault(final String parentName, final String defaultName) {
        if (StringUtils.isBlank(parentName)) {
            return defaultName;
        }
        return legacyName(parentName, defaultName);
    }

    /**
     * Tika 3.3.0's CompressorParser#setName, verbatim, including its missing dot in "gz" (fixed by TIKA-4705), with one
     * exception: a "gz" suffix without any dot made Tika 3.3.0 throw while parsing the parent, so no such entry was
     * ever indexed and the default name is returned.
     */
    private static String legacyName(final String parentName, final String defaultName) {
        if (parentName.endsWith(".tgz") || parentName.endsWith(".tbz") || parentName.endsWith(".tbz2")) {
            return parentName.substring(0, parentName.lastIndexOf(".")) + ".tar";
        }
        if (hasLegacyStrippedSuffix(parentName)) {
            final int lastDot = parentName.lastIndexOf(".");
            return lastDot < 0 ? defaultName : parentName.substring(0, lastDot);
        }
        return GzipUtils.getUncompressedFileName(parentName);
    }

    private static boolean hasLegacyStrippedSuffix(final String name) {
        return name.endsWith(".bz") || name.endsWith("gz") || name.endsWith(".bz2") || name.endsWith(".xz") ||
               name.endsWith(".zlib") || name.endsWith(".pack") || name.endsWith(".br");
    }
}
