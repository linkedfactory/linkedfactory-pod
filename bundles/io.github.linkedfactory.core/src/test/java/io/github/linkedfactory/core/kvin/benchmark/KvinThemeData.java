package io.github.linkedfactory.core.kvin.benchmark;

import io.github.linkedfactory.core.kvin.Kvin;
import io.github.linkedfactory.core.kvin.KvinTuple;
import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * Generates the data of the use-case themes of the benchmarks as an endless stream of puts.
 * <p>
 * Each instance continues where its last batch ended, so the times of its values increase from
 * batch to batch like those of a live data source. The data is generated with fixed seeds, so
 * two instances with the same namespace produce the same values. Times are epoch milliseconds,
 * starting at {@link #START_TIME}.
 */
public abstract class KvinThemeData {
	// 2023-11-14T22:13:20Z
	static final long START_TIME = 1_700_000_000_000L;
	static final long DAY = 24 * 60 * 60_000L;

	static final int PROCESS_PROPERTIES = 49;
	static final long PROCESS_START_INTERVAL = 90_000;
	static final long PROCESS_SECTION_DURATION = 30 * 60_000;
	static final String[] PROCESS_SECTIONS = {"start", "middle", "end"};

	static final int MACHINE_CHANNELS = 6;
	static final int MACHINE_SAMPLES = 250;
	static final long MACHINE_CYCLE = 30_000;

	static final long SENSOR_INTERVAL = 5_000;
	static final int SENSOR_SAMPLES_PER_PUT = 12;

	/**
	 * The values of the next put.
	 */
	abstract List<KvinTuple> nextBatch();

	/**
	 * A production line: a work piece starts every 90 seconds and passes the sections
	 * "start", "middle" and "end", 30 minutes apart. Each work piece has 49 process parameters
	 * of mixed types, recorded one per second after its start. Every work piece is a new item.
	 * <p>
	 * Each batch holds the values of the 90 seconds after the start of the next work piece: the
	 * entry of the work piece in the item {@code line}, its section "start" and its parameters,
	 * and the sections "middle" and "end" of the work pieces 20 and 40 places before it.
	 */
	static KvinThemeData process(String ns) {
		return new Process(ns);
	}

	/**
	 * A press-fit station: a part every 30 seconds, with an angle and a force curve of 250
	 * samples for each of six channels. All samples of a curve share the part's time stamp and
	 * are ordered by sequence number. Every part is a new item. Each batch holds one part.
	 */
	static KvinThemeData machine(String ns) {
		return new Machine(ns);
	}

	/**
	 * Plant monitoring: sensors report temperature, pressure, power and an energy counter every
	 * 5 seconds. Each batch holds one minute of data of all sensors.
	 */
	static KvinThemeData sensors(String ns, int sensors) {
		return new Sensors(ns, sensors);
	}

	static float round(double value, double resolution) {
		return (float) (Math.round(value / resolution) * resolution);
	}

	/**
	 * Process parameters of a work piece: name, kind, base value, noise, drift per work piece
	 * (tool wear) and sensor resolution.
	 */
	record ProcessParameter(String name, char kind, double base, double noise, double drift, double resolution) {
	}

	static List<ProcessParameter> processParameters() {
		Random random = new Random(100);
		List<ProcessParameter> parameters = new ArrayList<>();
		for (int p = 1; p <= PROCESS_PROPERTIES; p++) {
			parameters.add(switch (p % 7) {
				case 0 -> new ProcessParameter("meltTemperature" + p, 'f', 180 + 40 * random.nextDouble(), 0.4, 0.001, 0.1);
				case 1 -> new ProcessParameter("pressure" + p, 'f', 50 + 30 * random.nextDouble(), 0.2, -0.0005, 0.01);
				case 2 -> new ProcessParameter("spindleSpeed" + p, 'i', 1200 + 1800 * random.nextDouble(), 4, 0, 1);
				case 3 -> new ProcessParameter("torque" + p, 'f', 20 + 40 * random.nextDouble(), 0.3, 0.002, 0.1);
				case 4 -> new ProcessParameter("cycleTime" + p, 'd', 85 + 10 * random.nextDouble(), 0.5, 0, 0.001);
				case 5 -> new ProcessParameter("cycleCount" + p, 'l', 0, 0, 0, 1);
				default -> p % 2 == 0 ? new ProcessParameter("qualityOk" + p, 'b', 0.98, 0, 0, 1)
						: new ProcessParameter("toolId" + p, 's', 0, 0, 0, 1);
			});
		}
		return parameters;
	}

	static final class Process extends KvinThemeData {
		// the number of work pieces that start during one section
		static final int PIECES_PER_SECTION = (int) (PROCESS_SECTION_DURATION / PROCESS_START_INTERVAL);

		final Random random = new Random(200);
		final URI ctx = Kvin.DEFAULT_CONTEXT;
		final String ns;
		final URI line, workPiece, section;
		final List<ProcessParameter> parameters = processParameters();
		final URI[] properties;
		int piece;

		Process(String ns) {
			this.ns = ns;
			line = URIs.createURI(ns + "line");
			workPiece = URIs.createURI(ns + "workPiece");
			section = URIs.createURI(ns + "section");
			properties = parameters.stream().map(p -> URIs.createURI(ns + p.name())).toArray(URI[]::new);
		}

		@Override
		List<KvinTuple> nextBatch() {
			long start = START_TIME + piece * PROCESS_START_INTERVAL;
			URI item = item(piece);
			List<KvinTuple> tuples = new ArrayList<>(PROCESS_PROPERTIES + 1 + PROCESS_SECTIONS.length);
			tuples.add(new KvinTuple(ctx, line, workPiece, start, 0, item));
			// the work pieces that enter a section at the start of this one
			for (int s = 0; s < PROCESS_SECTIONS.length && piece - s * PIECES_PER_SECTION >= 0; s++) {
				tuples.add(new KvinTuple(ctx, item(piece - s * PIECES_PER_SECTION), section, start, 0,
						PROCESS_SECTIONS[s]));
			}
			for (int p = 0; p < parameters.size(); p++) {
				ProcessParameter parameter = parameters.get(p);
				double value = parameter.base() + parameter.drift() * piece + parameter.noise() * random.nextGaussian();
				Object v = switch (parameter.kind()) {
					case 'f' -> round(value, parameter.resolution());
					case 'd' -> Math.round(value / parameter.resolution()) * parameter.resolution();
					case 'i' -> (int) Math.round(value);
					case 'l' -> (long) piece + 100_000;
					case 'b' -> random.nextDouble() < parameter.base();
					default -> "T-" + (100 + piece / 250);
				};
				tuples.add(new KvinTuple(ctx, item, properties[p], start + (p + 1) * 1000L, 0, v));
			}
			piece++;
			return tuples;
		}

		URI item(int piece) {
			return URIs.createURI(ns + "workPiece" + piece);
		}
	}

	static final class Machine extends KvinThemeData {
		final Random random = new Random(200);
		final URI ctx = Kvin.DEFAULT_CONTEXT;
		final String ns;
		final URI[] angles = new URI[MACHINE_CHANNELS + 1], forces = new URI[MACHINE_CHANNELS + 1];
		int part;

		Machine(String ns) {
			this.ns = ns;
			for (int c = 1; c <= MACHINE_CHANNELS; c++) {
				angles[c] = URIs.createURI(ns + "channel" + c + "Angle");
				forces[c] = URIs.createURI(ns + "channel" + c + "Force");
			}
		}

		/**
		 * Generates the press-fit curves of the next part: per channel, the angle rises evenly
		 * to its end angle and the force rises quadratically to its maximum, both with sensor
		 * noise and rounded to the sensor resolution (0.01 degree, 1 N).
		 */
		@Override
		List<KvinTuple> nextBatch() {
			List<KvinTuple> tuples = new ArrayList<>(MACHINE_CHANNELS * 2 * MACHINE_SAMPLES);
			long time = START_TIME + part * MACHINE_CYCLE;
			URI item = URIs.createURI(ns + "part" + part);
			for (int c = 1; c <= MACHINE_CHANNELS; c++) {
				double endAngle = 35 + 10 * random.nextDouble();
				double maxForce = 8_000 + 4_000 * random.nextDouble();
				for (int s = 0; s < MACHINE_SAMPLES; s++) {
					double progress = s / (double) (MACHINE_SAMPLES - 1);
					float angle = round(endAngle * progress + 0.02 * random.nextGaussian(), 0.01);
					float force = round(maxForce * progress * progress + 5 * random.nextGaussian(), 1);
					tuples.add(new KvinTuple(ctx, item, angles[c], time, s, angle));
					tuples.add(new KvinTuple(ctx, item, forces[c], time, s, force));
				}
			}
			part++;
			return tuples;
		}
	}

	static final class Sensors extends KvinThemeData {
		final Random random = new Random(300);
		final URI ctx = Kvin.DEFAULT_CONTEXT;
		final URI temperature, pressure, power, energy;
		final URI[] sensors;
		final double[] baseTemperature, basePressure, nominalPower, energyWh;
		final boolean[] running;
		int sample;

		Sensors(String ns, int count) {
			temperature = URIs.createURI(ns + "temperature");
			pressure = URIs.createURI(ns + "pressure");
			power = URIs.createURI(ns + "power");
			energy = URIs.createURI(ns + "energy");
			sensors = new URI[count];
			baseTemperature = new double[count];
			basePressure = new double[count];
			nominalPower = new double[count];
			energyWh = new double[count];
			running = new boolean[count];
			for (int i = 0; i < count; i++) {
				sensors[i] = URIs.createURI(ns + "sensor" + (i + 1));
				baseTemperature[i] = 22 + 3 * random.nextGaussian();
				basePressure[i] = 6 + 0.2 * random.nextGaussian();
				nominalPower[i] = 5 + 10 * random.nextDouble();
				running[i] = random.nextDouble() < 0.8;
				energyWh[i] = 1_000_000 * random.nextDouble();
			}
		}

		@Override
		List<KvinTuple> nextBatch() {
			return nextBatch(SENSOR_SAMPLES_PER_PUT);
		}

		/**
		 * Generates the next readings of all sensors. Temperature follows a daily cycle,
		 * pressure varies around a set point, power depends on whether the machine runs, and
		 * the energy counter (Wh) integrates the power.
		 */
		List<KvinTuple> nextBatch(int samples) {
			List<KvinTuple> tuples = new ArrayList<>(samples * sensors.length * 4);
			for (int end = sample + samples; sample < end; sample++) {
				long time = START_TIME + sample * SENSOR_INTERVAL;
				double daily = Math.sin(2 * Math.PI * (time % DAY) / DAY);
				for (int i = 0; i < sensors.length; i++) {
					// machines switch on or off now and then
					if (random.nextDouble() < 0.002) {
						running[i] = !running[i];
					}
					double kw = running[i] ? nominalPower[i] * (1 + 0.03 * random.nextGaussian()) : 0;
					energyWh[i] += kw * SENSOR_INTERVAL / 3_600.0;
					tuples.add(new KvinTuple(ctx, sensors[i], temperature, time, 0,
							round(baseTemperature[i] + 2 * daily + (running[i] ? 1.5 : 0) + 0.05 * random.nextGaussian(), 0.1)));
					tuples.add(new KvinTuple(ctx, sensors[i], pressure, time, 0,
							round(basePressure[i] + 0.03 * random.nextGaussian(), 0.01)));
					tuples.add(new KvinTuple(ctx, sensors[i], power, time, 0, round(kw, 0.1)));
					tuples.add(new KvinTuple(ctx, sensors[i], energy, time, 0, (long) energyWh[i]));
				}
			}
			return tuples;
		}
	}
}
