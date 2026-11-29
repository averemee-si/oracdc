/**
 * This file is part of the oracdc project.
 * Copyright (c) 2018-present, A2 Rešitve d.o.o.
 * Authors: Aleksei Veremeev
 *
 * This program is offered under a commercial and under the AGPL license.
 * For commercial licensing, contact us at sales@a2.solutions.
 * For AGPL licensing, see below.
 *
 * AGPL licensing:
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public
 * License along with this program; see the file GNU-AGPL-v3.0.adoc.
 * If not, see <https://www.gnu.org/licenses/>.
 */

package solutions.a2.cdc.oracle.runtime.thread;

import static solutions.a2.cdc.oracle.runtime.config.Parameters.ARCHIVED_LOG_CAT_PARAM;
import static solutions.a2.cdc.oracle.runtime.config.Parameters.CONNECTION_PASSWORD_PARAM;
import static solutions.a2.cdc.oracle.runtime.config.Parameters.CONNECTION_URL_PARAM;
import static solutions.a2.cdc.oracle.runtime.config.Parameters.CONNECTION_USER_PARAM;
import static solutions.a2.cdc.oracle.runtime.config.Parameters.DISTRIBUTED_URL_PARAM;
import static solutions.a2.cdc.oracle.runtime.config.Parameters.DISTRIBUTED_WALLET_PARAM;
import static solutions.a2.cdc.oracle.runtime.config.Parameters.INTERNAL_DG4RAC_THREAD_PARAM;
import static solutions.a2.cdc.oracle.runtime.config.Parameters.INTERNAL_RAC_URLS_PARAM;
import static solutions.a2.cdc.oracle.runtime.config.Parameters.MAKE_DISTRIBUTED_ACTIVE_PARAM;
import static solutions.a2.cdc.oracle.runtime.config.Parameters.MAKE_STANDBY_ACTIVE_PARAM;
import static solutions.a2.cdc.oracle.runtime.config.Parameters.STANDBY_URL_PARAM;
import static solutions.a2.cdc.oracle.runtime.config.Parameters.STANDBY_WALLET_PARAM;
import static solutions.a2.cdc.oracle.runtime.config.Parameters.USE_RAC_PARAM;
import static solutions.a2.cdc.oracle.runtime.config.Parameters.ORA_TRANSACTION_IMPL_PARAM;
import static solutions.a2.cdc.oracle.runtime.config.Parameters.ORA_TRANSACTION_IMPL_CHRONICLE;
import static solutions.a2.cdc.oracle.runtime.config.Parameters.ORA_TRANSACTION_IMPL_OFFHEAP;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import oracle.jdbc.OracleConnection;
import solutions.a2.cdc.oracle.OraConnectionObjects;
import solutions.a2.cdc.oracle.OraRdbmsInfo;
import solutions.a2.cdc.oracle.OraCdcDistributedV$ArchivedLogImpl;
import solutions.a2.cdc.oracle.runtime.config.KafkaSourceConnectorConfig;
import solutions.a2.cdc.oracle.runtime.config.Parameters;
import solutions.a2.cdc.oracle.utils.Version;

/**
 * 
 * @author <a href="mailto:averemee@a2.solutions">Aleksei Veremeev</a>
 *
 */
public abstract class KafkaSourceConnectorBase extends SourceConnector {

	private static final Logger LOGGER = LogManager.getLogger(KafkaSourceConnectorBase.class);
	private static final String DB_PARAM_ERROR_GENERIC = "Database connection parameters are not properly set!";
	private static final String DB_PARAM_MUST_SET_WHEN = 
			"""
			
			=====================
			Parameter value '{}' must be set when parameter value '{}' is set!
			=====================
			
			""";
	private static final String DB_PARAM_MUST_SET_WHEN_TRUE =
			"""
			
			=====================
			Parameter '{}' must be set when '{}' set to true!
			=====================
			
			""";

	// Generated using 	https://patorjk.com/software/taag/#p=display&f=Ogre&t=A2%20oracdc
	private static final String LOGO =
		"""
			
		   _   ____                            _      
		  /_\\ |___ \\    ___  _ __ __ _  ___ __| | ___ 
		 //_\\\\  __) |  / _ \\| '__/ _` |/ __/ _` |/ __|
		/  _  \\/ __/  | (_) | | | (_| | (_| (_| | (__ 
		\\_/ \\_/_____|  \\___/|_|  \\__,_|\\___\\__,_|\\___|
		
		
		""";

	private Map<String, String> connectorProperties;
	private KafkaSourceConnectorConfig config;

	@Override
	public String version() {
		return Version.getVersion();
	}

	@Override
	public void start(Map<String, String> props) {
		LOGGER.info(LOGO);
		try {
			if (props.containsKey(ORA_TRANSACTION_IMPL_PARAM) &&
					Strings.CI.equals(props.get(ORA_TRANSACTION_IMPL_PARAM), ORA_TRANSACTION_IMPL_CHRONICLE)) {
				props.put(ORA_TRANSACTION_IMPL_PARAM, ORA_TRANSACTION_IMPL_OFFHEAP);
				LOGGER.warn(
						"""
						
						=====================
						The value {} for the {} parameter is no longer supported.
						The value for parameter {} is set to {}.
						Please replace the value {} of the parameter {} with {} in your connector definition file!
						=====================
						
						""",
						ORA_TRANSACTION_IMPL_CHRONICLE, ORA_TRANSACTION_IMPL_PARAM,
						ORA_TRANSACTION_IMPL_PARAM, ORA_TRANSACTION_IMPL_OFFHEAP,
						ORA_TRANSACTION_IMPL_CHRONICLE, ORA_TRANSACTION_IMPL_PARAM, ORA_TRANSACTION_IMPL_OFFHEAP);
			}
			config = new KafkaSourceConnectorConfig(props);
			connectorProperties = new HashMap<>();
			connectorProperties.putAll(config.originalsStrings());
			// Copy rest of params...
			config.values().forEach((k, v) -> {
				if (!connectorProperties.containsKey(k) && v != null) {
					if (v instanceof Password) {
						connectorProperties.put(k, "");
					} else if (v instanceof Boolean) {
						connectorProperties.put(k, ((Boolean) v).toString());
					} else if (v instanceof Short) {
						connectorProperties.put(k, ((Short) v).toString());
					} else if (v instanceof Integer) {
						connectorProperties.put(k, ((Integer) v).toString());
					} else if (v instanceof Long) {
						connectorProperties.put(k, ((Long) v).toString());
					} else if (v instanceof List<?> list) {
						// An empty LIST default is Collections.emptyList() or List.of(), depending on the Kafka version
						connectorProperties.put(k, String.join(",", list.stream().map(String::valueOf).toList()));
					} else {
						connectorProperties.put(k, (String) v);
					}
				}
			});
		} catch (ConfigException ce) {
			throw new ConnectException("Couldn't start oracdc due to coniguration error", ce);
		}

		if (StringUtils.isBlank(config.rdbmsUrl())) {
			LOGGER.error("Parameter '{}' must be set for running connector!",
					CONNECTION_URL_PARAM);
					throw new ConnectException(DB_PARAM_ERROR_GENERIC);
		}

		// V1.1.0 - a2.jdbc.url is mandatory parameter! No more separate a2.tns.admin and a2.tns.alias!!!
		checkDeprecatedTnsParameters(
				props, "a2.tns.admin", "a2.tns.alias", Parameters.CONNECTION_URL_PARAM);
		checkDeprecatedTnsParameters(
				props, "a2.distributed.tns.admin", "a2.distributed.tns.alias", DISTRIBUTED_URL_PARAM);

		if (StringUtils.isBlank(config.walletLocation())) {
			if (StringUtils.isBlank(config.rdbmsUser())) {
				LOGGER.error(DB_PARAM_MUST_SET_WHEN, CONNECTION_USER_PARAM, CONNECTION_URL_PARAM);
				throw new ConnectException(DB_PARAM_ERROR_GENERIC);
			}
			if (StringUtils.isBlank(
					config.rdbmsPassword())) {
				LOGGER.error(DB_PARAM_MUST_SET_WHEN, CONNECTION_PASSWORD_PARAM, CONNECTION_URL_PARAM);
				throw new ConnectException(DB_PARAM_ERROR_GENERIC);
			}
			LOGGER.info("Connection to RDBMS will be performed using Oracle username '{}'",
					config.rdbmsUser());
		} else {
			LOGGER.info("Connection to RDBMS will be performed using Oracle Wallet '{}'",
					config.walletLocation());
		}

		if (config.activateStandby()) {
			if (StringUtils.isBlank(config.standbyJdbcUrl())) {
				LOGGER.error(DB_PARAM_MUST_SET_WHEN_TRUE, STANDBY_URL_PARAM, MAKE_STANDBY_ACTIVE_PARAM);
				throw new ConnectException(DB_PARAM_ERROR_GENERIC);
			}
			if (StringUtils.isBlank(config.standbyWallet())) {
				LOGGER.error(DB_PARAM_MUST_SET_WHEN_TRUE, STANDBY_WALLET_PARAM, MAKE_STANDBY_ACTIVE_PARAM);
				throw new ConnectException(DB_PARAM_ERROR_GENERIC);
			}
			if (config.activateDistributed()) {
				LOGGER.warn(
						"""
						
						=====================
						When the '{}' parameter is set to true, the '{}' parameter must be set to false!
						=====================
						
						""", MAKE_STANDBY_ACTIVE_PARAM, MAKE_DISTRIBUTED_ACTIVE_PARAM);
			}
		}
		if (config.activateDistributed()) {
			if (StringUtils.isBlank(config.distributedWallet())) {
				LOGGER.error(DB_PARAM_MUST_SET_WHEN_TRUE,
						DISTRIBUTED_WALLET_PARAM,
						MAKE_DISTRIBUTED_ACTIVE_PARAM);
				throw new ConnectException(DB_PARAM_ERROR_GENERIC);
			}
		}

		if (config.activateDistributed()) {
			// When this set we need explicitly value of  a2.archived.log.catalog parameter
			if (!OraCdcDistributedV$ArchivedLogImpl.class.getCanonicalName()
					.equals(config.classLogMinerName())) {
				LOGGER.warn(
						"""
						
						=====================
						When {} set to true value of {} must be {}.
						Setting {} value to {}.
						=====================
						
						""",
						MAKE_DISTRIBUTED_ACTIVE_PARAM,
						ARCHIVED_LOG_CAT_PARAM,
						OraCdcDistributedV$ArchivedLogImpl.class.getCanonicalName(),
						ARCHIVED_LOG_CAT_PARAM,
						OraCdcDistributedV$ArchivedLogImpl.class.getCanonicalName());
			}
			connectorProperties.put(ARCHIVED_LOG_CAT_PARAM, 
					OraCdcDistributedV$ArchivedLogImpl.class.getCanonicalName());
		}
		try {
			config.getOraRowScnField();
			config.getOraRowTsField();
			config.getOraCommitScnField();
			config.getOraRowOpField();

			config.getOraUsernameField();
			config.getOraOsUsernameField();
			config.getOraHostnameField();
			config.getOraAuditSessionIdField();
			config.getOraSessionInfoField();
			config.getOraClientIdField();
		} catch (IllegalArgumentException iae) {
			throw new ConnectException(iae);
		}
	}

	@Override
	public List<Map<String, String>> taskConfigs(int maxTasks) {
		final List<Map<String, String>> configs = new ArrayList<>();
		List<String> instances = null;
		List<String> urls = null;
		List<String> threads = null;
		boolean isRac = false;
		boolean isSingleInstDg4Rac = false;
		if (config.useRac()) {
			try (OracleConnection connection = (OracleConnection) OraConnectionObjects.getConnection(config)) {
				instances = OraRdbmsInfo.getInstances(connection);
				if (instances.size() > 0) {
					if (instances.size() > maxTasks) {
						LOGGER.error(
								"""
								
								=====================
								Number of Oracle RAC instances for connection '{}'
									is {}, but Kafka Connect 'tasks.max' parameter is set to {}!
								Please set value of 'tasks.max' parameter to {} and restart connector!
								=====================
								
								""",
								config.rdbmsUrl(),
								instances.size(), maxTasks, instances.size());
						throw new ConnectException("Please increase value of 'tasks.max' parameter!");
					}
					isRac = true;
					urls = OraRdbmsInfo.generateRacJdbcUrls(
							(String )connection.getProperties().get(OracleConnection.CONNECTION_PROPERTY_DATABASE),
							instances);
					final StringBuilder sb = new StringBuilder(0x100);
					urls.forEach(url -> sb.append("\n\t").append(url));
					LOGGER.info(
							"""
							
							=====================
							'{}' Oracle RAC instances found.
							To connect to them, the JDBC URLs listed below will be used:{}
							=====================
							
							""", instances.size(), sb.toString());
				} else {
					LOGGER.warn(
							"""
							
							=====================
							The '{}' parameter is set to 'true', but Oracle RAC is not detected!
							The connector continues to operate with the '{}'='false' parameter.
							=====================
							
							""", USE_RAC_PARAM, USE_RAC_PARAM);
					connectorProperties.put(USE_RAC_PARAM, Boolean.FALSE.toString());
				}
			} catch (SQLException sqle) {
				LOGGER.error(
						"""
						
						=====================
						'{}'
						errorCode={}, SQLState = '{}'
						=====================
						
						""", sqle.getMessage(), sqle.getErrorCode(), sqle.getSQLState());
				throw new ConnectException(sqle);
			}
		} else if (config.activateStandby()) {
			try (OracleConnection connection = (OracleConnection) OraConnectionObjects.getStandbyConnection(config)) {
				threads = OraRdbmsInfo.getStandbyThreads(connection);
				isSingleInstDg4Rac = threads.size() > 1; 
				if (isSingleInstDg4Rac) {
					if (threads.size() > maxTasks) {
						LOGGER.error(
								"""
								
								=====================
								Number of Oracle RAC instances for connection '{}'
									is {}, but Kafka Connect 'tasks.max' parameter is set to {}!
								Please set value of 'tasks.max' parameter to {} and restart connector!
								=====================
								
								""",
								config.standbyJdbcUrl(), threads.size(), maxTasks, threads.size());
						throw new ConnectException("Please increase value of 'tasks.max' parameter!");
					}
					LOGGER.info(
							"""
							
							=====================
							'{}' Oracle Sigle Instance DataGuard for RAC redo threads detected.
							=====================
							
							""", threads.size());
				}
			} catch (SQLException sqle) {
				if (sqle.getErrorCode() == OraRdbmsInfo.ORA_12514) {
					//ORA-12514, TNS:listener does not currently know of service requested in connect descriptor
					LOGGER.error(
							"""
							
							=====================
							'{}'
							errorCode={}, SQLState = '{}'
							Unable to connect to:
								{} as '{}'!
							Please check Oracle DataGuard connection parameters!
							=====================
							
							""",
							sqle.getMessage(), sqle.getErrorCode(), sqle.getSQLState(),
							config.standbyJdbcUrl(), config.standbyPrivilege());
				} else if (sqle.getErrorCode() == OraRdbmsInfo.ORA_1017) {
					//ORA-01017: invalid username/password; logon denied
					LOGGER.error(
							"""
							
							=====================
							'{}'
							errorCode={}, SQLState = '{}'
							Unable to connect to:
								'{}' as '{}' using wallet at '{}'!
							Please review Oracle Support Services Note 
								"java.sql.SQLException: ORA-01017: invalid username/password; logon denied" While Trying To Run The Program With Stored Credentials In The Wallet (Doc ID 2438265.1)!
							on https://support.oracle.com/rs?type=doc&id=2438265.1
							=====================
							
							""",
							sqle.getMessage(), sqle.getErrorCode(), sqle.getSQLState(),
							config.standbyJdbcUrl(), config.standbyPrivilege(), config.standbyWallet());
				} else {
					LOGGER.error(
							"""
							
							=====================
							'{}'
							errorCode={}, SQLState = '{}'
							Unable to connect to:
								{} as '{}'!
							Please check Oracle DataGuard connection parameters!
							=====================
							
							""", sqle.getMessage(), sqle.getErrorCode(), sqle.getSQLState(),
							config.standbyJdbcUrl(), config.standbyPrivilege());
				}
				throw new ConnectException(sqle);
			}
		}
		if (isRac) {
			// We need to replace JDBC URL...
			connectorProperties.put(INTERNAL_RAC_URLS_PARAM, String.join(",", urls));
			for (int i = 0; i < instances.size(); i++) {
				configs.add(connectorProperties);
				LOGGER.info("Done with configuration of task #{} for Oracle RAC instance '{}'",
						i, instances.get(i));
			}
		} else if (isSingleInstDg4Rac) {
			connectorProperties.put(INTERNAL_DG4RAC_THREAD_PARAM, String.join(",", threads));
			for (int i = 0; i < instances.size(); i++) {
				configs.add(connectorProperties);
				LOGGER.info("Done with configuration of task#{} for Oracle Single Instance DataGuard for RAC thread# '{}'",
						i, threads.get(i));
			}
		} else {
			configs.add(connectorProperties);
		}
		return configs;
	}

	@Override
	public ConfigDef config() {
		return KafkaSourceConnectorConfig.config();
	}

	private void checkDeprecatedTnsParameters(final Map<String, String> props,
			final String tnsAdminParam, final String tnsAliasParam, final String jdbcUrlParam) {
		if (props.containsKey(tnsAdminParam) || props.containsKey(tnsAliasParam)) {
			LOGGER.error(
					"""
					
					=====================
					Parameters '{}' and '{}' are deprecated!!!
					To connect using TNS alias please set '{}' with JDBC URL format below:
						jdbc:oracle:thin:@<alias_name>?TNS_ADMIN=<directory_with_tnsnames_sqlnet>
					For example:
						jdbc:oracle:thin:@prod_db?TNS_ADMIN=/u01/app/oracle/product/21.3.0/dbhome_1/network/admin/
					For more information on JDBC URL format please see Oracle® Database JDBC Java API Reference, Release 26ai -
						https://docs.oracle.com/en/database/oracle/oracle-database/26/jajdb/
					=====================
					
					""",
					tnsAdminParam, tnsAliasParam, jdbcUrlParam);
			throw new ConnectException(DB_PARAM_ERROR_GENERIC);
		}
	}

}
