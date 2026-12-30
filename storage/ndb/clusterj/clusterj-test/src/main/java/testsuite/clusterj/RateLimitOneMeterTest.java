/*
   Copyright (c) 2026, Hopsworks and/or its affiliates.

   This program is free software; you can redistribute it and/or modify
   it under the terms of the GNU General Public License, version 2.0,
   as published by the Free Software Foundation.

   This program is designed to work with certain software (including
   but not limited to OpenSSL) that is licensed under separate terms,
   as designated in a particular file or component or in included license
   documentation.  The authors of MySQL hereby grant you an additional
   permission to link the program and your derivative works with the
   separately licensed software that they have either included with
   the program or referenced in the documentation.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU General Public License, version 2.0, for more details.

   You should have received a copy of the GNU General Public License
   along with this program; if not, write to the Free Software
   Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA
*/

package testsuite.clusterj;

import com.mysql.clusterj.ClusterJHelper;

import org.junit.NamedOnly;

import testsuite.clusterj.model.RateLimitRow;

/**
 * RONDB-1158: an account's ClusterJ and SQL transactions draw on one
 * meter, the USER its alias names. The ndb_quota MTR test
 * ndb_clusterj_sql_one_meter runs it by name after filling table rl_cj and
 * draining USER rl_one_user with SQL as rl_one_acct, its alias; nothing
 * has charged rl_fresh_user, the target of alias rl_fresh_acct. AllTests
 * runs it only by name.
 */
@NamedOnly("run by ndb_quota.ndb_clusterj_sql_one_meter")
public class RateLimitOneMeterTest extends AbstractClusterJTest {

    @Override
    public void localSetUp() {
        loadProperties();
        sessionFactory = ClusterJHelper.getSessionFactory(props);
        session = sessionFactory.getSession();
    }

    public void testDrainedAccountIsRefusedAtOnce() {
        session.setRateLimitUser("rl_one_acct");
        try {
            session.find(RateLimitRow.class, 1);
            error("the first read as rl_one_acct was not refused");
        } catch (RuntimeException ex) {
            if (!RateLimitTest.isThrottled(ex)) {
                error("the first read as rl_one_acct failed with " + ex);
            }
        }
        failOnError();
    }

    public void testFreshAccountIsNotRefused() {
        session.setRateLimitUser("rl_fresh_acct");
        RateLimitRow row = session.find(RateLimitRow.class, 1);
        errorIfNotEqual("the first read as rl_fresh_acct",
                        1, row == null ? null : row.getVal());
        failOnError();
    }
}
