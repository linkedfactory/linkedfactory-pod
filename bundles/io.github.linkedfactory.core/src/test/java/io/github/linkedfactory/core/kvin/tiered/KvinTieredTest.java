package io.github.linkedfactory.core.kvin.tiered;

import io.github.linkedfactory.core.kvin.Kvin;
import io.github.linkedfactory.core.kvin.KvinTuple;
import io.github.linkedfactory.core.kvin.leveldb.KvinLevelDbArchiver;
import io.github.linkedfactory.core.kvin.util.KvinTupleGenerator;
import net.enilink.commons.iterator.IExtendedIterator;
import net.enilink.commons.iterator.NiceIterator;
import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;
import org.apache.commons.io.FileUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

@Ignore
public class KvinTieredTest {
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
		kvinTiered = new KvinTiered(tempDir);
	}

	@After
	public void cleanup() throws IOException {
		kvinTiered.close();
		FileUtils.deleteDirectory(tempDir);
	}

	@Test
	public void shouldDoPut() throws ExecutionException, InterruptedException {
		// continuing incremental put on kvinTiered
		kvinTiered.put(tupleGenerator.setStartTime(1672614000000L).generate());
		kvinTiered.put(tupleGenerator.setStartTime(1673218800000L).generate());
		IExtendedIterator<KvinTuple> storeIterator = kvinTiered.hotStore.fetchAll();
		int recordCount = 0;
		while (storeIterator.hasNext()) {
			storeIterator.next();
			recordCount++;
		}
		assertEquals(2000, recordCount);

		kvinTiered.runArchival();
		kvinTiered.put(tupleGenerator.setStartTime(1673823600000L).generate());

		assertTrue(new File(kvinTiered.archiveLocation).listFiles().length > 0); // main folder
		assertTrue(new File(kvinTiered.archiveLocation, "iceberg/metadata").isDirectory()); // Iceberg value table

		storeIterator = kvinTiered.hotStore.fetchAll();
		recordCount = 0;
		while (storeIterator.hasNext()) {
			storeIterator.next();
			recordCount++;
		}
		assertEquals(1000, recordCount);
	}

	@Test
	public void shouldDoFetch() throws ExecutionException, InterruptedException {
		kvinTiered.put(tupleGenerator.setStartTime(1672614000000L).generate());
		kvinTiered.runArchival();
		kvinTiered.put(tupleGenerator.setStartTime(1673218800000L).generate());

		URI item = URIs.createURI("http://localhost:8080/linkedfactory/demofactory/" + 1);
		IExtendedIterator<KvinTuple> tuples = kvinTiered.fetch(item,
				URIs.createURI("http://example.org/unknown-property"), Kvin.DEFAULT_CONTEXT, 0);
		assertNotNull(tuples);
		assertEquals(0, tuples.toList().size());

		tuples = kvinTiered.fetch(item,
				URIs.createURI("http://example.org/1"), Kvin.DEFAULT_CONTEXT, 0);
		assertNotNull(tuples);
		assertTrue(tuples.toList().size() > 0);
	}

	@Test
	public void shouldFetchProperties() throws ExecutionException, InterruptedException {
		kvinTiered.put(tupleGenerator.setStartTime(1672614000000L).generate());
		kvinTiered.runArchival();
		kvinTiered.put(tupleGenerator.setStartTime(1673218800000L).generate());

		URI item = URIs.createURI("http://localhost:8080/linkedfactory/demofactory/" + 5);
		IExtendedIterator<URI> properties = kvinTiered.properties(item, null);

		assertNotNull(properties);
		assertTrue(properties.toList().size() > 0);
	}

	@Test
	public void testMultiThreading() throws InterruptedException {
		kvinTiered.put(tupleGenerator.setStartTime(1672614000000L).generate());

		URI item = URIs.createURI("http://localhost:8080/linkedfactory/demofactory/" + 1);
		URI item2 = URIs.createURI("http://localhost:8080/linkedfactory/demofactory/" + 2);
		URI item3 = URIs.createURI("http://localhost:8080/linkedfactory/demofactory/" + 3);
		URI property = URIs.createURI("http://example.org/" + 1);
		IExtendedIterator<KvinTuple> it1 = kvinTiered.fetch(item, property, Kvin.DEFAULT_CONTEXT, 2);
		it1.hasNext();

		Thread archiver = new Thread(() -> {
			System.out.println("start archival");
			kvinTiered.runArchival();
			System.out.println("finished archival");
		});
		archiver.start();

		for (KvinTuple t1 : it1) {
			System.out.println("t1: " + t1);
			IExtendedIterator<KvinTuple> it2 = kvinTiered.fetch(item2, property, Kvin.DEFAULT_CONTEXT, 1);
			while (it2.hasNext()) {
				System.out.println("t2: " + it2.next());
			}
		}

		Thread.sleep(10);

		for (KvinTuple t3 : kvinTiered.fetch(item3, property, Kvin.DEFAULT_CONTEXT, 2)) {
			System.out.println("t3: " + t3);
		}

		archiver.join();
	}
}
