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

#include "admin_auth.hpp"
#include "api_key.hpp"
#include "config_structs.hpp"
#include "constants.hpp"

#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

void sendJsonError(
    const drogon::HttpResponsePtr &resp,
    const std::function<void(const drogon::HttpResponsePtr &)> &callback,
    drogon::HttpStatusCode code,
    const std::string &message) {
  rapidjson::StringBuffer buffer;
  rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
  writer.StartObject();
  writer.Key("error");
  writer.String(message.c_str());
  writer.EndObject();
  resp->setBody(buffer.GetString());
  resp->setContentTypeCode(drogon::CT_APPLICATION_JSON);
  resp->setStatusCode(code);
  callback(resp);
}

bool requireAdmin(
    const drogon::HttpRequestPtr &req,
    const drogon::HttpResponsePtr &resp,
    const std::function<void(const drogon::HttpResponsePtr &)> &callback) {
  if (!globalConfigs.security.apiKey.useHopsworksAPIKeys) {
    return true;  // Only possible with .Security.InsecureAllowAll
  }
  RS_Status status =
      authenticate_admin(req->getHeader(API_KEY_NAME_LOWER_CASE));
  if (status.http_code != HTTP_CODE::SUCCESS) {
    sendJsonError(resp, callback,
                  static_cast<drogon::HttpStatusCode>(status.http_code),
                  status.message);
    return false;
  }
  return true;
}
