package io.github.linkedfactory.core.kvin.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.FileNotFoundException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.attribute.PosixFilePermissions;

import static org.junit.Assert.*;

public class NioLocalFileSystemTest {
	@Rule
	public TemporaryFolder temporary = new TemporaryFolder();

	// a new instance, as the cached file system may come from another configuration
	private static FileSystem fileSystem(Configuration conf) throws Exception {
		return FileSystem.newInstance(URI.create("file:///"), conf);
	}

	@Test
	public void storesUseTheFileSystemUnlessThePropertiesNameAnother() throws Exception {
		Configuration conf = KvinIcebergOptions.builder(temporary.getRoot().toString()).build().newHadoopConfiguration();
		try (FileSystem fs = fileSystem(conf)) {
			assertSame(NioLocalFileSystem.class, fs.getClass());
		}

		Configuration other = KvinIcebergOptions.builder(temporary.getRoot().toString())
				.hadoopProperty("fs.file.impl", LocalFileSystem.class.getName()).build().newHadoopConfiguration();
		try (FileSystem fs = fileSystem(other)) {
			assertSame(LocalFileSystem.class, fs.getClass());
		}
	}

	@Test
	public void setsThePermissionsOfCreatedFilesAndDirectories() throws Exception {
		Configuration conf = KvinIcebergOptions.builder(temporary.getRoot().toString()).build().newHadoopConfiguration();
		java.nio.file.Path root = temporary.getRoot().toPath();
		try (FileSystem fs = fileSystem(conf)) {
			Path dir = new Path(root.resolve("dir").toUri());
			assertTrue(fs.mkdirs(dir, new FsPermission((short) 0750)));
			assertEquals("rwxr-x---", PosixFilePermissions.toString(Files.getPosixFilePermissions(root.resolve("dir"))));

			Path file = new Path(dir, "file");
			try (FSDataOutputStream out = fs.create(file, new FsPermission((short) 0640), false, 4096, (short) 1, 1024, null)) {
				out.write(1);
			}
			assertEquals("rw-r-----", PosixFilePermissions.toString(Files.getPosixFilePermissions(root.resolve("dir/file"))));
			// the checksum file of the checksummed file system
			assertTrue(Files.exists(root.resolve("dir/.file.crc")));

			fs.setPermission(file, new FsPermission((short) 0604));
			assertEquals("rw----r--", PosixFilePermissions.toString(Files.getPosixFilePermissions(root.resolve("dir/file"))));

			// the sticky bit has no POSIX file permission and is set by Hadoop
			fs.setPermission(dir, new FsPermission((short) 01755));
			assertEquals("rwxr-xr-x", PosixFilePermissions.toString(Files.getPosixFilePermissions(root.resolve("dir"))));

			assertThrows(FileNotFoundException.class,
					() -> fs.setPermission(new Path(dir, "missing"), new FsPermission((short) 0644)));
		}
	}
}
