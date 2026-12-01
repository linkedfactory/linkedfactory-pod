package io.github.linkedfactory.core.kvin.iceberg;

import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.permission.FsPermission;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.attribute.PosixFilePermission;
import java.util.EnumSet;
import java.util.Set;

/**
 * Hadoop's local file system, with permissions set by Java instead of a {@code chmod} process.
 * <p>
 * Without Hadoop's native library, {@link RawLocalFileSystem} starts a {@code chmod} process for
 * every file and directory it creates. An Iceberg commit creates about ten files, so the
 * processes take most of the time of a small commit. This file system sets the permissions
 * with {@link Files#setPosixFilePermissions}, and falls back to Hadoop for permissions that
 * have no POSIX file permission, such as the sticky bit, and for file systems without POSIX
 * permissions.
 */
public class NioLocalFileSystem extends LocalFileSystem {
	public NioLocalFileSystem() {
		super(new Raw());
	}

	/**
	 * The file system without checksums, whose permissions are set by Java.
	 */
	static class Raw extends RawLocalFileSystem {
		private static final PosixFilePermission[] BITS = {
				PosixFilePermission.OTHERS_EXECUTE, PosixFilePermission.OTHERS_WRITE, PosixFilePermission.OTHERS_READ,
				PosixFilePermission.GROUP_EXECUTE, PosixFilePermission.GROUP_WRITE, PosixFilePermission.GROUP_READ,
				PosixFilePermission.OWNER_EXECUTE, PosixFilePermission.OWNER_WRITE, PosixFilePermission.OWNER_READ
		};

		@Override
		public void setPermission(Path p, FsPermission permission) throws IOException {
			short mode = permission.toShort();
			if ((mode & ~0777) != 0) {
				super.setPermission(p, permission);
				return;
			}
			java.nio.file.Path file = pathToFile(p).toPath();
			try {
				Files.setPosixFilePermissions(file, toPosix(mode));
			} catch (UnsupportedOperationException e) {
				super.setPermission(p, permission);
			} catch (NoSuchFileException e) {
				throw new FileNotFoundException("File " + p + " does not exist");
			}
		}

		static Set<PosixFilePermission> toPosix(short mode) {
			Set<PosixFilePermission> permissions = EnumSet.noneOf(PosixFilePermission.class);
			for (int bit = 0; bit < BITS.length; bit++) {
				if ((mode & (1 << bit)) != 0) {
					permissions.add(BITS[bit]);
				}
			}
			return permissions;
		}
	}
}
