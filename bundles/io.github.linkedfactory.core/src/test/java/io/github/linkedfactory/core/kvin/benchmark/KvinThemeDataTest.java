package io.github.linkedfactory.core.kvin.benchmark;

import io.github.linkedfactory.core.kvin.KvinTuple;
import net.enilink.komma.core.URIs;
import org.junit.Test;

import java.util.List;
import java.util.function.Function;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class KvinThemeDataTest {
	static final String NS = "http://example.org/test/";

	@Test
	public void sameNamespaceGivesSameValues() {
		for (Function<String, KvinThemeData> theme : List.<Function<String, KvinThemeData>>of(
				KvinThemeData::process, KvinThemeData::machine, ns -> KvinThemeData.sensors(ns, 5))) {
			KvinThemeData a = theme.apply(NS), b = theme.apply(NS);
			for (int i = 0; i < 50; i++) {
				assertEquals(a.nextBatch(), b.nextBatch());
			}
		}
	}

	@Test
	public void timesIncreaseFromBatchToBatch() {
		for (KvinThemeData data : List.of(KvinThemeData.process(NS), KvinThemeData.machine(NS),
				KvinThemeData.sensors(NS, 5))) {
			long previousMax = Long.MIN_VALUE;
			for (int i = 0; i < 100; i++) {
				List<KvinTuple> batch = data.nextBatch();
				long min = batch.stream().mapToLong(t -> t.time).min().orElseThrow();
				assertTrue(data + " batch " + i, min > previousMax);
				previousMax = batch.stream().mapToLong(t -> t.time).max().orElseThrow();
			}
		}
	}

	@Test
	public void processBatchMovesEarlierWorkPiecesToTheNextSections() {
		KvinThemeData data = KvinThemeData.process(NS);
		List<KvinTuple> batch = List.of();
		for (int i = 0; i <= 40; i++) {
			batch = data.nextBatch();
		}
		// the work piece itself, its 49 parameters, and three section changes
		assertEquals(1 + KvinThemeData.PROCESS_PROPERTIES + 3, batch.size());
		List<String> sections = batch.stream()
				.filter(t -> t.property.equals(URIs.createURI(NS + "section")))
				.map(t -> t.item.localPart() + "=" + t.value)
				.toList();
		assertEquals(List.of("workPiece40=start", "workPiece20=middle", "workPiece0=end"), sections);
	}

	@Test
	public void batchSizes() {
		assertEquals(KvinThemeData.MACHINE_CHANNELS * 2 * KvinThemeData.MACHINE_SAMPLES,
				KvinThemeData.machine(NS).nextBatch().size());
		assertEquals(KvinThemeData.SENSOR_SAMPLES_PER_PUT * 5 * 4, KvinThemeData.sensors(NS, 5).nextBatch().size());
	}
}
