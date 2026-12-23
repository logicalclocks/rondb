/*
 * Copyright (C) 2026 Hopsworks AB
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of the GNU General Public License
 * as published by the Free Software Foundation; either version 2
 * of the License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program; if not, write to the Free Software
 * Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301,
 * USA.
 */

#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_ADMIN_AUTH_HPP_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_ADMIN_AUTH_HPP_

#include <functional>
#include <string>

#include <drogon/drogon.h>

// Answers the request with the given status and {"error": message}
void sendJsonError(
    const drogon::HttpResponsePtr &resp,
    const std::function<void(const drogon::HttpResponsePtr &)> &callback,
    drogon::HttpStatusCode code,
    const std::string &message);

/*
 * For endpoints that change or show the state of the whole server and not
 * that of one project, such as ttl-purge and slow-scans, whose output names
 * the databases and tables of all projects. Their handlers must call this
 * first. A key that is merely valid (authenticate_empty) may belong to a user
 * of any single project, so it is not enough, for reading either. The one
 * exception is reading ttl-purge, which needs no key at all by default: see
 * .TTLPurge.ReadRequiresAuth.
 *
 * Returns true if the caller may proceed: the request has an admin key, see
 * authenticate_admin(), or API keys are not in use. Otherwise it has answered
 * the request and the handler must return.
 */
bool requireAdmin(
    const drogon::HttpRequestPtr &req,
    const drogon::HttpResponsePtr &resp,
    const std::function<void(const drogon::HttpResponsePtr &)> &callback);

#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_ADMIN_AUTH_HPP_
