package io.github.linkedfactory.core.kvin.tiered;

import io.github.linkedfactory.core.kvin.Kvin;
import io.github.linkedfactory.core.kvin.KvinTuple;
import io.github.linkedfactory.core.kvin.util.KvinTupleGenerator;
import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;
import org.apache.commons.io.FileUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.time.Duration;
import java.time.temporal.ChronoUnit;

import static org.junit.Assert.*;

public class ArchiveRetentionTest {
	static String itemTemplate = "http://localhost:8080/linkedfactory/demofactory/{}";
	static String propertyTemplate = "http://example.org/{}";
	KvinTupleGenerator tupleGenerator;
	KvinTiered kvinTiered;
	File tempDir;

	@Before
	public void setup() throws IOException {
		tempDir = Files.createTempDirectory("kvinTiered").toFile();
		tupleGenerator = new KvinTupleGenerator()
				.setItems(10)
				.setPropertiesPerItem(10)
				.setValuesPerProperty(10)
				.setItemPattern(itemTemplate)
				.setPropertyPattern(propertyTemplate);
	}

	@After
	public void cleanup() throws IOException {
		FileUtils.deleteDirectory(tempDir);
	}

	/**
	 * Tests if data is cleaned up according to a particular retention period.
	 *
	 */
	@Test
	public void testRetentionPeriod() throws IOException {
		URI item3 = URIs.createURI("http://localhost:8080/linkedfactory/demofactory/" + 3);
		URI property = URIs.createURI("http://example.org/" + 1);

		long now = System.currentTimeMillis();
		long weekDuration = Duration.of(7, ChronoUnit.DAYS).toMillis();

		kvinTiered = new KvinTiered(tempDir, null, (Duration) null);

		kvinTiered.put(tupleGenerator.setStartTime(now - weekDuration * 4).generate());
		kvinTiered.put(tupleGenerator.setStartTime(now - weekDuration * 2).generate());
		kvinTiered.put(tupleGenerator.setStartTime(now).generate());

		kvinTiered.runArchival();

		assertEquals(2, kvinTiered.fetch(item3, property, Kvin.DEFAULT_CONTEXT,
				KvinTuple.TIME_MAX_VALUE, now, 2, 0, null).toList().size());
		assertEquals(2, kvinTiered.fetch(item3, property, Kvin.DEFAULT_CONTEXT,
				now - weekDuration * 2, 0, 2, 0, null).toList().size());

		kvinTiered.close();

		kvinTiered = new KvinTiered(tempDir, null, Duration.of(7, ChronoUnit.DAYS));
		kvinTiered.runArchival();

		assertEquals(2, kvinTiered.fetch(item3, property, Kvin.DEFAULT_CONTEXT,
				KvinTuple.TIME_MAX_VALUE, now, 2, 0, null).toList().size());
		assertEquals(0, kvinTiered.fetch(item3, property, Kvin.DEFAULT_CONTEXT,
				now - weekDuration * 2, 0, 2, 0, null).toList().size());

		kvinTiered.close();
	}
}
