/*
 * This file is part of the RonDB REST API Server
 * Copyright (c) 2024, 2026, Hopsworks and/or its affiliates.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, version 3.
 *
 * This program is distributed in the hope that it will be useful, but
 * WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU
 * General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */

package config

import (
	"encoding/json"
	"errors"
	"fmt"

	"hopsworks.ai/rdrs2/internal/log"
)

type Internal struct {
	PreAllocatedBuffers uint32
	OperationIDMaxSize  uint32
}

func (i *Internal) Validate() error {
	if i.PreAllocatedBuffers == 0 {
		log.Warnf("PreAllocatedBuffers is set to 0. It may impact performance")
	}

	return nil
}

type GRPC struct {
	Enable     bool
	ServerIP   string
	ServerPort uint16
}

func (g *GRPC) Validate() error {
	if g.Enable {
		return errors.New("gRPC not supported in this RonDB version")
	}
	return nil
}

type REST struct {
	Enable     bool
	ServerIP   string
	ServerPort uint16
	// Dedicated probe listener (ping/health only, never authenticated);
	// mirrors REST.ProbeEnable / REST.ProbePort in config_structs_def.hpp.
	ProbeEnable bool
	ProbePort   uint16
	// Connection-lifetime limits on the main port. 0 disables the
	// per-connection request limit, but keeps the server's built-in 60s
	// idle timeout (it does not disable idle closing). Mirror
	// REST.MaxKeepaliveRequests / REST.IdleConnectionTimeoutS.
	MaxKeepaliveRequests   uint32
	IdleConnectionTimeoutS uint32
	// Directory for temporary request-body files; empty keeps Drogon's
	// default of ./uploads. Mirrors REST.UploadPath.
	UploadPath string
}

// RateLimit mirrors the server's top-level .RateLimit section (RONDB-978):
// USER rate limiting policy for this server's NDB traffic. Identity is
// "apikey" or "username"; both derive from the request's Hopsworks API key,
// so the server rejects Enable without .Security.APIKey.UseHopsworksAPIKeys.
type RateLimit struct {
	Enable     bool
	Identity   string
	FullAPIKey bool
}

func (r *RateLimit) Validate() error {
	if r.Identity != "apikey" && r.Identity != "username" {
		return errors.New("RateLimit.Identity must be 'apikey' or 'username'")
	}
	if r.Identity == "username" && r.FullAPIKey {
		return errors.New("RateLimit.FullAPIKey requires RateLimit.Identity 'apikey'")
	}
	return nil
}

func (g *REST) Validate() error {
	if g.Enable {
		if g.ServerIP == "" {
			return errors.New("the REST server IP cannot be empty")
		} else if g.ServerPort == 0 {
			return errors.New("the REST server port cannot be empty")
		}
		if g.ProbeEnable && g.ProbePort == 0 {
			return errors.New("the REST probe port cannot be empty")
		}
	}
	return nil
}

type MySQLServer struct {
	IP   string
	Port uint16
}

func (m *MySQLServer) Validate() error {
	if m.IP == "" {
		return errors.New("MySQL server IP cannot be empty")
	} else if m.Port == 0 {
		return errors.New("MySQL server port cannot be empty")
	}
	return nil
}

type Testing struct {
	MySQL                MySQL
	MySQLMetadataCluster MySQL
}

func (t *Testing) Validate() error {
	if err := t.MySQL.Validate(); err != nil {
		return err
	}

	if len(t.MySQLMetadataCluster.Servers) == 0 {
		t.MySQLMetadataCluster = t.MySQL
	}
	if err := t.MySQLMetadataCluster.Validate(); err != nil {
		return err
	}

	return nil
}

type MySQL struct {
	Servers  []MySQLServer
	User     string
	Password string
}

func (t Testing) GenerateMysqldConnectStringDataCluster() string {
	// user:password@tcp(IP:Port)/
	return fmt.Sprintf("%s:%s@tcp(%s:%d)/",
		t.MySQL.User,
		t.MySQL.Password,
		t.MySQL.Servers[0].IP,
		t.MySQL.Servers[0].Port)
}

func (t Testing) GenerateMysqldConnectStringMetadataCluster() string {
	// user:password@tcp(IP:Port)/
	return fmt.Sprintf("%s:%s@tcp(%s:%d)/",
		t.MySQLMetadataCluster.User,
		t.MySQLMetadataCluster.Password,
		t.MySQLMetadataCluster.Servers[0].IP,
		t.MySQLMetadataCluster.Servers[0].Port)
}

func (m *MySQL) Validate() error {

	if len(m.Servers) < 1 {
		return errors.New("at least one MySQL server has to be defined")
	} else if len(m.Servers) > 1 {
		return errors.New("we do not support specifying more than one MySQL server yet")
	}

	for _, server := range m.Servers {
		if err := server.Validate(); err != nil {
			return err
		}
	}

	if m.User == "" {
		return errors.New("the MySQL user cannot be empty")
	}
	return nil
}

type Mgmd struct {
	IP   string
	Port uint16
}

func (m *Mgmd) Validate() error {
	if m.IP == "" {
		return errors.New("the Management server IP cannot be empty")
	} else if m.Port == 0 {
		return errors.New("the Management server port cannot be empty")
	}
	return nil
}

type RonDB struct {
	Mgmds []Mgmd

	// Connection pool size. Default 1
	ConnectionPoolSize uint32

	// This is the list of node ids to force the connections to be assigned to specific node ids.
	// If this property is specified and connection pool size is not the default,
	// the number of node ids must match the connection pool size
	NodeIDs []uint32

	// Connection retry attempts.
	ConnectionRetries         uint32
	ConnectionRetryDelayInSec uint32

	// Transient error retry count and initial delay
	OpRetryOnTransientErrorsCount uint32
	OpRetryInitialDelayInMS       uint32
	OpRetryJitterInMS             uint32
}

func (r *RonDB) Validate() error {
	if len(r.Mgmds) < 1 {
		return errors.New("at least one Management server has to be defined")
	} else if len(r.Mgmds) > 1 {
		return errors.New("we do not support specifying more than one Management server yet")
	}
	for _, server := range r.Mgmds {
		if err := server.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func (r RonDB) GenerateMgmdConnectString() string {
	mgmd := r.Mgmds[0]
	return fmt.Sprintf("%s:%d",
		mgmd.IP,
		mgmd.Port,
	)
}

type TestParameters struct {
	ClientCertFile string
	ClientKeyFile  string
}

func (t *TestParameters) Validate() error {
	return nil
}

type APIKey struct {
	UseHopsworksAPIKeys    bool
	CacheRefreshIntervalMS uint32
	PreloadThreads         uint32
}

func (a *APIKey) Validate() error {
	if a.CacheRefreshIntervalMS == 0 {
		return errors.New("CacheRefreshIntervalMS cannot be 0")
	}

	if a.PreloadThreads == 0 {
		return errors.New("PreloadThreads must be greater than 0")
	}

	return nil
}

type TLS struct {
	EnableTLS                  bool
	RequireAndVerifyClientCert bool
	CertificateFile            string
	PrivateKeyFile             string
	RootCACertFile             string
	TestParameters             TestParameters
}

func (t *TLS) Validate() error {
	if IsUnitTest() {
		// In case of unit tests, we create dummy certificates
		return nil
	}

	if t.EnableTLS {
		if t.CertificateFile == "" || t.PrivateKeyFile == "" {
			return errors.New("cannot enable TLS if `CertificateFile` or `PrivateKeyFile` is not set")
		}
	} else {
		if t.RequireAndVerifyClientCert {
			return errors.New("cannot require client certs if TLS is not enabled")
		}
	}

	return t.TestParameters.Validate()
}

// The settings of .TTLPurge that the tests need. With ReadRequiresAuth, the
// GET endpoints of ttl-purge need an admin key, as PUT always does.
type TTLPurge struct {
	ReadRequiresAuth bool
}

type Security struct {
	TLS    TLS
	APIKey APIKey
}

func (c *Security) Validate() error {
	err := c.TLS.Validate()
	if err != nil {
		return err
	}

	err = c.APIKey.Validate()
	if err != nil {
		return err
	}

	return nil
}

/*
The RDRS is tested on a regular basis by RonDB's MTR tests. These MTR tests
have a config file defined for the RDRS in `mysql-test/suite/rdrs/include/have_rdrs.inc`.

Therefore, when committing a change to this struct or its defaults, change
the corresponding file for the MTR tests as well.
*/
type AllConfigs struct {
	Internal             Internal
	RateLimit            RateLimit
	REST                 REST
	GRPC                 GRPC
	RonDB                RonDB
	RonDBMetadataCluster RonDB
	Security             Security
	TTLPurge             TTLPurge
	Log                  log.LogConfig
	Testing              Testing
}

func (c *AllConfigs) Validate() error {
	var err error
	if err = c.GRPC.Validate(); err != nil {
		return err
	} else if err = c.REST.Validate(); err != nil {
		return err
	} else if err = c.RateLimit.Validate(); err != nil {
		return err
	} else if err = c.RonDB.Validate(); err != nil {
		return fmt.Errorf("Config.RonDB: %s", err)
	} else if err = c.Testing.Validate(); err != nil {
		return err
	} else if err = c.Security.Validate(); err != nil {
		return err
	}

	// c.RonDBMetaCluster is optional. Copy the cluster
	// connection information from c.RonDB if it is not
	// set by the user
	if len(c.RonDBMetadataCluster.Mgmds) == 0 {
		c.RonDBMetadataCluster = c.RonDB
	}

	if err = c.RonDBMetadataCluster.Validate(); err != nil {
		return fmt.Errorf("Config.RonDBMetadataCluster: %s", err)
	}

	return nil
}

func (c AllConfigs) String() string {
	b, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return fmt.Sprintf("error marshaling configs; error: %v", err)
	}
	return string(b)
}
