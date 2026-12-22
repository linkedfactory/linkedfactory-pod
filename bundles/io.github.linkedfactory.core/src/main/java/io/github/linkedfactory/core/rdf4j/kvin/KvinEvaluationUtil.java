package io.github.linkedfactory.core.rdf4j.kvin;

import io.github.linkedfactory.core.kvin.Kvin;
import io.github.linkedfactory.core.kvin.KvinTuple;
import io.github.linkedfactory.core.rdf4j.common.BNodeWithValue;
import io.github.linkedfactory.core.rdf4j.common.query.AsyncIterator;
import io.github.linkedfactory.core.rdf4j.common.query.CompositeBindingSet;
import io.github.linkedfactory.core.rdf4j.kvin.query.Parameters;
import net.enilink.commons.iterator.IExtendedIterator;
import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;
import org.eclipse.rdf4j.common.iteration.AbstractCloseableIteration;
import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.common.iteration.EmptyIteration;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.base.CoreDatatype;
import org.eclipse.rdf4j.model.impl.NumericLiteral;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.Dataset;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryBindingSet;

import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static io.github.linkedfactory.core.rdf4j.common.Conversions.*;
import static io.github.linkedfactory.core.rdf4j.kvin.KvinEvaluationStrategy.getVarValue;

public class KvinEvaluationUtil {
	/** Efficient long literal implementation for time field */
	static class LongLiteral extends NumericLiteral {
		final long value;

		LongLiteral(long value) {
			super(value, CoreDatatype.XSD.LONG);
			this.value = value;
		}

		@Override
		public final long longValue() {
			return value;
		}
	}

	private final Kvin kvin;
	private final Supplier<ExecutorService> executorService;
	private final Predicate<URI> readableContexts;

	public KvinEvaluationUtil(Kvin kvin, Supplier<ExecutorService> executorService, Predicate<URI> readableContexts) {
		this.kvin = kvin;
		this.executorService = executorService;
		this.readableContexts = readableContexts;
	}

	public static net.enilink.komma.core.URI toKommaUri(Value value) {
		if (value instanceof IRI) {
			String valueStr = value.toString();
			// -> KVIN should not allow relative URIs in the future
			// remove scheme for relative URIs
			if (valueStr.startsWith("r:")) {
				valueStr = valueStr.substring(2);
			}
			return URIs.createURI(valueStr);
		}
		return null;
	}

	public CloseableIteration<BindingSet> evaluate(
			KvinEvaluationStrategy strategy,
			BindingSet bs, Parameters params, StatementPattern stmt, Dataset dataset) {
		net.enilink.komma.core.URI item = toKommaUri(getVarValue(stmt.getSubjectVar(), bs));
		if (item == null) {
			return new EmptyIteration<>();
		}

		ParameterValues pv = new ParameterValues(params, bs);

		// if one of the required parameters is not bound then return an empty iteration
		if (!pv.hasRequiredParameters(params)) {
			return new EmptyIteration<>();
		}

		final Var predVar = stmt.getPredicateVar();
		final Value predValue = getVarValue(predVar, bs);
		final Var contextVar = stmt.getContextVar();
		final Value contextValue = contextVar != null ? getVarValue(contextVar, bs) : null;
		return evaluate(strategy, List.of(item), predValue == null ? Collections.emptyList() : List.of(toKommaUri(predValue)),
				toKommaUri(contextValue), pv, params, bs, stmt, dataset);
	}

	protected CloseableIteration<BindingSet> evaluate(
			KvinEvaluationStrategy strategy, List<URI> items, List<URI> properties, URI context,
			ParameterValues pv, Parameters params, BindingSet baseBindings, StatementPattern stmt, Dataset dataset) {
		// contexts given by GRAPH may differ from the default graphs of the query and are checked here
		if (context != null && !readableContexts.test(context)) {
			return new EmptyIteration<>();
		}
		final ValueFactory vf = strategy.getValueFactory();
		// the value of item is already known at this point
		// if item is null then it would have to be fetched from the
		// value store, i.e. all available items must be traversed
		// with getDescendants(...)
		final Var objectVar = stmt.getObjectVar();
		final Var contextVar = stmt.getContextVar();

		final net.enilink.komma.core.URI[] finalContext = {context};
		final Value[] contextValue = {null};
		if (finalContext[0] == null && dataset.getDefaultGraphs().isEmpty()) {
			finalContext[0] = Kvin.DEFAULT_CONTEXT;
			contextValue[0] = vf.createIRI(finalContext[0].toString());
		}

		long begin = getLongValue(pv.fromValue, 0L);
		long end = getLongValue(pv.toValue, KvinTuple.TIME_MAX_VALUE);
		long limit = getLongValue(pv.limitValue, 0);
		final long interval = getLongValue(pv.intervalValue, 0);

		final String aggregationFunc;
		if (params.aggregationFunction != null) {
			aggregationFunc = pv.aggregationFuncValue instanceof IRI ? ((IRI) pv.aggregationFuncValue).getLocalName() :
					pv.aggregationFuncValue.stringValue();
		} else {
			aggregationFunc = null;
		}

		Var time = params.time;
		// do not use time as start and end if an aggregation func is used
		// since it leads to wrong/incomplete results
		if (time != null && aggregationFunc == null) {
			// use time as begin and end
			if (pv.timeValue instanceof Literal) {
				long timestamp = ((Literal) pv.timeValue).longValue();
				begin = timestamp;
				end = timestamp;
				// do not set a limit, as multiple values may exist for the same point in time with different sequence numbers
				limit = 0;
			} else {
				// invalid value for time, e.g. an IRI
			}
		}

		Integer seqNrValueInt = pv.seqNrValue == null ? null : ((Literal) pv.seqNrValue).intValue();
		Integer nanosValueInt = pv.nanosValue == null ? null : ((Literal) pv.nanosValue).intValue();

		final Var subjectVar = stmt.getSubjectVar();
		final boolean addSubjectBinding = !subjectVar.isConstant() && !baseBindings.hasBinding(subjectVar.getName());
		final boolean addObjectBinding = !objectVar.isConstant() && !baseBindings.hasBinding(objectVar.getName()) &&
				// only create binding if var is named or it is referenced somewhere
				(!objectVar.isAnonymous() || strategy.getScanner().hasReferences(objectVar));
		final Var predVar = stmt.getPredicateVar();
		final long beginFinal = begin, endFinal = end, limitFinal = limit;
		final CloseableIteration<BindingSet> iteration = new AbstractCloseableIteration<BindingSet>() {
			final Thread creator = Thread.currentThread();
			IExtendedIterator<KvinTuple> it;
			URI currentProperty;
			Value currentPropertyValue;
			int index;
			BindingSet next;
			boolean skipProperty;
			Iterator<IRI> defaultGraphs;
			final Set<URI> itemsWithValues = new HashSet<>();

			/**
			 * Fetches the values from the next default graph. Each item takes its values from the first default
			 * graph that has values for it.
			 */
			boolean fetchFromNextDefaultGraph() {
				if (it != null) {
					it.close();
					it = null;
				}
				if (defaultGraphs == null) {
					defaultGraphs = dataset.getDefaultGraphs().iterator();
				}
				while (defaultGraphs.hasNext()) {
					URI contextUri = toKommaUri(defaultGraphs.next());
					List<URI> remainingItems = items.stream().filter(item -> !itemsWithValues.contains(item)).toList();
					if (!items.isEmpty() && remainingItems.isEmpty()) {
						return false;
					}
					it = kvin.fetch(remainingItems, properties, contextUri, endFinal, beginFinal, limitFinal, interval, aggregationFunc);
					if (it.hasNext()) {
						currentProperty = null;
						return true;
					}
					it.close();
					it = null;
				}
				return false;
			}

			@Override
			public boolean hasNext() throws QueryEvaluationException {
				if (next != null) {
					return true;
				}
				if (it == null && !isClosed()) {
					// System.out.println("item=" + item + " property=" + currentProperty + " bindings=" + bs);

					// create iterator with values for property
					if (finalContext[0] != null) {
						it = kvin.fetch(items, properties, finalContext[0], endFinal, beginFinal, limitFinal, interval, aggregationFunc);
					} else {
						fetchFromNextDefaultGraph();
					}
				}
				if (it != null) {
					if (isClosed()) {
						// close underlying iterator if iteration was closed asynchronously (due to query timeout)
						handleClose();
						return false;
					}
					next = computeNext();
					if (isClosed()) {
						// close underlying iterator if iteration was closed asynchronously (due to query timeout)
						handleClose();
						next = null;
					}
				}
				return next != null;
			}

			@Override
			public BindingSet next() throws QueryEvaluationException {
				if (next == null) {
					throw new NoSuchElementException();
				}
				BindingSet result = next;
				next = null;
				return result;
			}

			BindingSet computeNext() {
				do {
					BindingSet result = computeNextInGraph();
					if (result != null) {
						return result;
					}
				} while (finalContext[0] == null && fetchFromNextDefaultGraph());
				close();
				return null;
			}

			BindingSet computeNextInGraph() {
				while (it.hasNext()) {
					KvinTuple tuple = it.next();
					itemsWithValues.add(tuple.item);
					// check if current property is changed
					if (!tuple.property.equals(currentProperty)) {
						// reset index
						index = -1;

						currentProperty = tuple.property;
						currentPropertyValue = toRdfValue(currentProperty, vf);

						// filters tuples by property if endpoint does not support the filtering by property
						skipProperty = !properties.isEmpty() && !properties.contains(currentProperty);
					}

					// filters tuples by property if endpoint does not support the filtering by property
					if (skipProperty) {
						continue;
					}

					// adds a zero-based index to each returned tuple
					index++;

					// filters any tuple that does not match the requested seqNr, if any
					if (seqNrValueInt != null && seqNrValueInt.intValue() != tuple.seqNr) {
						continue;
					}

					// filters any tuple that does not match the requested nanoseconds, if any
					if (nanosValueInt != null && nanosValueInt.intValue() != tuple.nanos) {
						continue;
					}

					// filters any tuple that does not match the requested index, if any
					if (pv.indexValue != null && (!pv.indexValue.isLiteral() || ((Literal) pv.indexValue).intValue() != index)) {
						continue;
					}

					CompositeBindingSet newBs = new CompositeBindingSet(baseBindings);
					if (params.value != null) {
						Value rdfValue = toRdfValue(tuple.value, vf);
						if (pv.valueValue == null) {
							newBs.addBinding(params.value.getName(), rdfValue);
						} else if (!pv.valueValue.equals(rdfValue)) {
							continue;
						}
					}
					if (params.valueJson != null) {
						Value rdfValue = toJsonRdfValue(tuple.value, vf);
						if (pv.valueJsonValue == null) {
							newBs.addBinding(params.valueJson.getName(), rdfValue);
						} else if (!pv.valueJsonValue.equals(rdfValue)) {
							continue;
						}
					}
					if (addSubjectBinding) {
						Value subjectValue = toRdfValue(tuple.item, vf);
						newBs.addBinding(subjectVar.getName(), subjectValue);
					}
					if (addObjectBinding) {
						Value objectValue = BNodeWithValue.create(tuple, false);
						newBs.addBinding(objectVar.getName(), objectValue);
					}
					if (!predVar.isConstant()) {
						newBs.addBinding(predVar.getName(), currentPropertyValue);
					}
					if (time != null && !time.isConstant() && !baseBindings.hasBinding(time.getName())) {
						newBs.addBinding(time.getName(), new LongLiteral(tuple.time));
					}
					if (contextVar != null && !contextVar.isConstant()) {
						newBs.addBinding(contextVar.getName(), contextValue[0]);
					}
					if (params.seqNr != null && pv.seqNrValue == null) {
						newBs.addBinding(params.seqNr.getName(), vf.createLiteral(tuple.seqNr));
					}
					if (params.nanos != null && pv.nanosValue == null) {
						newBs.addBinding(params.nanos.getName(), vf.createLiteral(tuple.nanos));
					}
					if (params.index != null && pv.indexValue == null) {
						newBs.addBinding(params.index.getName(), vf.createLiteral(index));
					}
					return newBs;
				}
				return null;
			}

			@Override
			public void remove() throws QueryEvaluationException {
				throw new UnsupportedOperationException();
			}

			@Override
			protected void handleClose() throws QueryEvaluationException {
				// do only directly close if current thread is creator
				if (it != null && Thread.currentThread() == creator) {
					it.close();
					it = null;
				}
			}
		};
		return iteration;
	}

	public CloseableIteration<BindingSet> evaluate(
			KvinEvaluationStrategy strategy, List<BindingSet> bindingSets, Parameters params,
			StatementPattern stmt, Dataset dataset) {
		final Var subjectVar = stmt.getSubjectVar();
		final Var predVar = stmt.getPredicateVar();
		final Iterator<BindingSet> bindingSetIterator = bindingSets.iterator();
		return new AbstractCloseableIteration<>() {
			ParameterValues pv;
			Value contextValue;
			final List<CloseableIteration<BindingSet>> iterators = new ArrayList<>(5);
			CloseableIteration<BindingSet> it;
			BindingSet last, savedNext;
			final Map<Value, Set<Value>> currentItems = new LinkedHashMap<>();

			@Override
			public boolean hasNext() throws QueryEvaluationException {
				if (it == null || !it.hasNext()) {
					if (it != null) {
						it.close();
						it = null;
					}
					if (! iterators.isEmpty()) {
						it = iterators.remove(0);
					}
					while (iterators.size() < 5) {
						if (currentItems.isEmpty()) {
							pv = null;
							contextValue = null;
							while (savedNext != null || bindingSetIterator.hasNext()) {
								BindingSet bs = savedNext != null ? savedNext : bindingSetIterator.next();
								savedNext = null;

								var itemValue = getVarValue(subjectVar, bs);
								if (itemValue == null) {
									continue;
								}

								final Value predValue = getVarValue(predVar, bs);

								ParameterValues currentPv = new ParameterValues(params, bs);
								Value currentContext = getVarValue(stmt.getContextVar(), bs);
								if ((pv == null || currentPv.equals(pv)) && (contextValue == null || contextValue.equals(currentContext))) {
									var itemProperties = currentItems.computeIfAbsent(itemValue, v -> new LinkedHashSet<>());
									if (predValue != null) {
										itemProperties.add(predValue);
									}
									if (pv == null) {
										pv = currentPv;
									}
									if (contextValue == null) {
										contextValue = currentContext;
									}
									last = bs;
								} else {
									savedNext = bs;
									break;
								}
							}
						}

						while (!currentItems.isEmpty() && iterators.size() < 5) {
							List<URI> items = new ArrayList<>();
							List<URI> properties = new ArrayList<>();
							Set<Value> propertyValues = null;
							for (var itemsIt = currentItems.entrySet().iterator(); itemsIt.hasNext(); ) {
								var entry = itemsIt.next();
								if (propertyValues != null && !entry.getValue().equals(propertyValues)) {
									break;
								}
								itemsIt.remove();
								propertyValues = entry.getValue();
								items.add(toKommaUri(entry.getKey()));
							}
							for (Value propertyValue : propertyValues) {
								properties.add(toKommaUri(propertyValue));
							}

							QueryBindingSet baseBindings = new QueryBindingSet(last);
							if (!subjectVar.isConstant()) {
								baseBindings.removeBinding(subjectVar.getName());
							}
							if (!predVar.isConstant()) {
								baseBindings.removeBinding(predVar.getName());
							}

							if (it == null) {
								it = evaluate(strategy, items, properties,
										toKommaUri(contextValue), pv, params, baseBindings, stmt, dataset);
							} else {
								final ParameterValues finalPv = pv;
								iterators.add(new AsyncIterator<>(() -> evaluate(strategy, items, properties,
										toKommaUri(contextValue), finalPv, params, baseBindings, stmt, dataset),
										executorService));
							}
						}
						if (currentItems.isEmpty()) {
							break;
						}
					}
				}
				return it != null && it.hasNext();
			}

			@Override
			public BindingSet next() throws QueryEvaluationException {
				if (hasNext()) {
					return it.next();
				}
				throw new NoSuchElementException();
			}

			@Override
			public void remove() throws QueryEvaluationException {
				throw new UnsupportedOperationException();
			}

			@Override
			protected void handleClose() throws QueryEvaluationException {
				if (it != null) {
					it.close();
				}
			}
		};
	}

	static class ParameterValues {
		final Value fromValue;
		final Value toValue;
		final Value limitValue;
		final Value intervalValue;
		final Value aggregationFuncValue;
		final Value seqNrValue;
		final Value nanosValue;
		final Value indexValue;
		final Value timeValue;
		final Value valueValue;
		final Value valueJsonValue;

		ParameterValues(Parameters params, BindingSet bs) {
			fromValue = getVarValue(params.from, bs);
			toValue = getVarValue(params.to, bs);
			limitValue = getVarValue(params.limit, bs);
			intervalValue = getVarValue(params.interval, bs);
			aggregationFuncValue = getVarValue(params.aggregationFunction, bs);
			seqNrValue = getVarValue(params.seqNr, bs);
			nanosValue = getVarValue(params.nanos, bs);
			indexValue = getVarValue(params.index, bs);
			timeValue = getVarValue(params.time, bs);
			valueValue = getVarValue(params.value, bs);
			valueJsonValue = getVarValue(params.valueJson, bs);
		}

		boolean hasRequiredParameters(Parameters params) {
			return !(params.from != null && fromValue == null || params.to != null && toValue == null
					|| params.limit != null && limitValue == null || params.interval != null && intervalValue == null
					|| params.aggregationFunction != null && aggregationFuncValue == null);
		}

		@Override
		public boolean equals(Object o) {
			if (this == o) return true;
			if (o == null || getClass() != o.getClass()) return false;
			ParameterValues that = (ParameterValues) o;
			return Objects.equals(fromValue, that.fromValue) && Objects.equals(toValue, that.toValue) && Objects.equals(limitValue, that.limitValue) && Objects.equals(intervalValue, that.intervalValue) && Objects.equals(aggregationFuncValue, that.aggregationFuncValue) && Objects.equals(seqNrValue, that.seqNrValue) && Objects.equals(nanosValue, that.nanosValue) && Objects.equals(indexValue, that.indexValue) && Objects.equals(timeValue, that.timeValue);
		}

		@Override
		public int hashCode() {
			return Objects.hash(fromValue, toValue, limitValue, intervalValue, aggregationFuncValue, seqNrValue, nanosValue, indexValue, timeValue);
		}
	}
}
