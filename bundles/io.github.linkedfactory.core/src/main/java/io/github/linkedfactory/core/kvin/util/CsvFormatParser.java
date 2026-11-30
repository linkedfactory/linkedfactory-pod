/*
 * Copyright (c) 2024 Fraunhofer IWU.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.linkedfactory.core.kvin.util;

import com.google.common.math.DoubleMath;
import com.google.common.primitives.Ints;
import com.google.common.primitives.Longs;
import com.opencsv.CSVParser;
import com.opencsv.CSVParserBuilder;
import com.opencsv.CSVReader;
import com.opencsv.CSVReaderBuilder;
import com.opencsv.exceptions.CsvValidationException;
import io.github.linkedfactory.core.kvin.Kvin;
import io.github.linkedfactory.core.kvin.KvinTuple;
import net.enilink.commons.iterator.NiceIterator;
import net.enilink.commons.util.Pair;
import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class CsvFormatParser {
	protected final static Logger logger = LoggerFactory.getLogger(CsvFormatParser.class);
	protected final static Pattern itemProperty = Pattern.compile("(?:((?:@|>|[^>@])+)@)?((?:@|>|[^>@])+)");
	protected final URI base;
	protected final List<Pair<URI, URI>> itemProperties;
	protected CSVReader csvReader;
	protected char separator;
	protected URI context = Kvin.DEFAULT_CONTEXT;
	protected int seqNrColumn = -1;
	protected int nanosColumn = -1;

	public CsvFormatParser(URI base, char separator, InputStream content) throws IOException {
		this.base = base;
		this.separator = separator;
		CSVParser parser = new CSVParserBuilder()
				.withSeparator(separator)
				.withIgnoreQuotations(true)
				.build();
		csvReader = new CSVReaderBuilder(new InputStreamReader(content))
				.withSkipLines(0)
				.withCSVParser(parser)
				.build();
		try {
			String[] header = csvReader.readNext();
			if (header != null) {
				seqNrColumn = findColumn(header, "seqNr");
				nanosColumn = findColumn(header, "nanos");
				itemProperties = parseHeader(header, 1);
			} else {
				itemProperties = null;
			}
		} catch (CsvValidationException e) {
			throw new IOException(e);
		}
	}

	URI toUri(String uriOrName) {
		if (uriOrName == null) {
			uriOrName = "";
		}
		URI uri;
		if (uriOrName.startsWith("<") && uriOrName.endsWith(">")) {
			uri = createURI(uriOrName.substring(1, uriOrName.length() - 1));
		} else if (uriOrName.isEmpty()) {
			uri = base;
		} else {
			uri = createURI(uriOrName);
		}
		return uri;
	}

	protected URI createURI(String uriString) {
		if (uriString == null || uriString.isEmpty()) {
			throw new IllegalArgumentException("URI string is null or empty");
		}
		if (containsWhitespace(uriString)) {
			throw new IllegalArgumentException("URI string contains whitespace: '" + uriString + "'");
		}
		// Further URI validation can be added here if needed
		var result = URIs.createURI(uriString);
		if (result.isRelative()) {
			if (base.isHierarchical()) {
				return result.resolve(base);
			} else {
				return base.appendLocalPart(uriString);
			}
		}
		return result;
	}

	int findColumn(String[] header, String name) {
		// first column is time column
		for (int i = 1; i < header.length; i++) {
			if (header[i] != null && header[i].trim().equals(name)) {
				return i;
			}
		}
		return -1;
	}

	List<Pair<URI, URI>> parseHeader(String[] header, int startIndex) {
		List<Pair<URI, URI>> itemProperties = new ArrayList<>(header.length);
		for (int i = 0; i < startIndex; i++) {
			itemProperties.add(null);
		}
		for (int i = startIndex; i < header.length; i++) {
			// skip seqNr and nanos columns
			if (i == seqNrColumn || i == nanosColumn) {
				itemProperties.add(null);
				continue;
			}
			Matcher m = itemProperty.matcher(header[i].trim());
			if (m.matches()) {
				URI itemUri = toUri(m.group(1));
				URI propertyUri = toUri(m.group(2));
				itemProperties.add(new Pair<>(itemUri, propertyUri));
			} else {
				itemProperties.add(new Pair<>(toUri(""), toUri(header[i].trim())));
			}
		}
		return itemProperties;
	}

	public NiceIterator<KvinTuple> parse() {
		return new NiceIterator<KvinTuple>() {
			String[] line;
			KvinTuple tuple;
			long time;
			int nanos;
			int seqNr;
			int column;

			void nextLine() throws CsvValidationException, IOException {
				if (csvReader != null) {
					column = 1;
					line = csvReader.readNext();
					if (line != null) {
						Long timeValue = Longs.tryParse(line[0]);
						if (timeValue != null) {
							time = timeValue;
							if (seqNrColumn >= 0) {
								Integer seqNrValue = Ints.tryParse(line[seqNrColumn]);
								if (seqNrValue != null) {
									seqNr = seqNrValue;
								} else {
									String value = line[seqNrColumn];
									line = null;
									throw new CsvValidationException(
											String.format("Invalid seqNr format %s; expected integer", value));
								}
							}
							if (nanosColumn >= 0) {
								Integer nanosValue = Ints.tryParse(line[nanosColumn].trim());
								if (nanosValue != null && nanosValue >= 0 && nanosValue <= KvinTuple.NANOS_MAX_VALUE) {
									nanos = nanosValue;
								} else {
									String value = line[nanosColumn];
									line = null;
									throw new CsvValidationException(String.format(
											"Invalid nanos format %s; expected integer from 0 to %d", value,
											KvinTuple.NANOS_MAX_VALUE));
								}
							}
						} else {
							String value = line[0];
							line = null;
							throw new CsvValidationException(
									String.format("Invalid time format %s; expected long timestamp", value));
						}
					}
				}
			}

			@Override
			public boolean hasNext() {
				if (tuple != null) {
					return true;
				}
				try {
					if (line == null) {
						nextLine();
					}
					if (line != null) {
						while (tuple == null) {
							if (column >= line.length || column >= itemProperties.size()) {
								nextLine();
								if (line == null) {
									break;
								}
							}
							Pair<URI, URI> itemProperty = itemProperties.get(column);
							if (itemProperty != null && column < line.length) {
								String valueStr = line[column].trim();
								Object value = parseValue(valueStr);
								tuple = new KvinTuple(context, itemProperty.getFirst(),
										itemProperty.getSecond(), time, nanos, seqNr, value);
							}
							column++;
						}
					}
				} catch (Exception e) {
					logger.error("Exception while parsing", e);
					try {
						if (csvReader != null) {
							csvReader.close();
							csvReader = null;
						}
					} catch (IOException ioe) {
						// ignore
						logger.error("Exception while closing CSV parser", ioe);
					}
					throw new RuntimeException(e);
				}
				if (tuple == null) {
					close();
				}
				return tuple != null;
			}

			@Override
			public KvinTuple next() {
				ensureHasNext();
				KvinTuple next = tuple;
				tuple = null;
				return next;
			}

			@Override
			public void close() {
				try {
					if (csvReader != null) {
						csvReader.close();
						csvReader = null;
					}
				} catch (IOException e) {
					// ignore
					logger.error("Exception while closing CSV parser", e);
				}
			}
		};
	}

	Object parseValue(String valueStr) {
		if (valueStr.startsWith("\"") && valueStr.endsWith("\"") ||
				valueStr.startsWith("'") && valueStr.endsWith("'")) {
			// this is definitely a string
			return valueStr.substring(1, valueStr.length() - 1);
		}
		Object value = valueStr;
		Double doubleValue = tryParseDouble(valueStr);
		if (doubleValue == null) {
			String valueStrLowerCase = valueStr.toLowerCase();
			if ("true".equals(valueStrLowerCase)) {
				return true;
			} else if ("false".equals(valueStrLowerCase)) {
				return false;
			}
			if (valueStr.contains(",")) {
				String cleanedValueStr;
				if (valueStr.lastIndexOf(',') < valueStr.lastIndexOf('.')) {
					// convert numbers like 123,456.78 to 123456.78
					cleanedValueStr = valueStr.replace(",", "");
				} else {
					// convert numbers like 123.456,78 to 123456.78
					cleanedValueStr = valueStr.replace(".", "")
							.replace(",", ".");
				}
				doubleValue = tryParseDouble(cleanedValueStr);
			}
		}
		if (doubleValue != null) {
			if (DoubleMath.isMathematicalInteger(doubleValue) && !valueStr.contains(".")) {
				value = doubleValue.longValue();
			} else {
				value = doubleValue;
			}
		}
		// TODO - support json values
		return value;
	}

	private static Double tryParseDouble(String value) {
		if (value.isEmpty() || value.charAt(value.length() - 1) <= ' ') {
			return null;
		}
		char first = value.charAt(0);
		if (!((first >= '0' && first <= '9') || first == '+' || first == '-'
				|| first == '.' || first == 'N' || first == 'I')) {
			return null;
		}
		try {
			return Double.parseDouble(value);
		} catch (NumberFormatException ignored) {
			return null;
		}
	}

	public CsvFormatParser setContext(URI context) {
		this.context = context;
		return this;
	}

	public URI getContext() {
		return context;
	}

	protected static boolean containsWhitespace(String str) {
		if (str == null || str.isEmpty()) {
			return false;
		}

		int length = str.length();
		for (int i = 0; i < length; i++) {
			if (Character.isWhitespace(str.charAt(i))) {
				return true; // Short-circuits the moment whitespace is found
			}
		}
		return false;
	}
}
