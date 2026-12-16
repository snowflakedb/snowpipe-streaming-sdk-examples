// Send ten rows through an Elastic channel and confirm them with callbacks.

#include <snowflake/ingest/streaming/client.h>
#include <snowflake/ingest/streaming/elastic_channel.h>

#include <any>
#include <chrono>
#include <condition_variable>
#include <ctime>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <sstream>
#include <string>
#include <utility>

namespace sn = snowflake::ingest::streaming;

namespace {

// Replace these with your existing target table. Authentication lives in profile.json.
constexpr const char* kDatabase = "MY_DATABASE";
constexpr const char* kSchema = "MY_SCHEMA";
constexpr const char* kTable = "MY_TABLE";
constexpr int kRowCount = 10;

std::string RandomSuffix() {
  std::random_device rd;
  return std::to_string(std::mt19937_64(rd())());
}

std::string Now() {
  std::time_t now = std::time(nullptr);
  std::tm local{};
  localtime_r(&now, &local);
  std::ostringstream out;
  out << std::put_time(&local, "%Y-%m-%d %H:%M:%S");
  return out.str();
}

// Prints the error if the call failed. Returns whether it succeeded.
template <typename T>
bool Ok(const sn::Result<T>& result, const char* what) {
  if (!result.has_value()) std::cerr << what << " failed: " << result.error().message() << "\n";
  return result.has_value();
}

}  // namespace

int main() {
  // The table client uses the default streaming pipe; no CREATE PIPE is needed.
  sn::TableClientOptions options;
  options.client_name = "quickstart-" + RandomSuffix();
  options.db_name = kDatabase;
  options.schema_name = kSchema;
  options.table_name = kTable;
  options.profile_json = "profile.json";

  sn::Result<std::unique_ptr<sn::StreamingIngestClient>> client_result =
      sn::StreamingIngestClient::CreateFromTable(options);
  if (!Ok(client_result, "Create client")) return 1;
  sn::StreamingIngestClient& client = **client_result;

  // Elastic channels are managed by Snowflake, so there is no channel name to choose.
  sn::Result<std::shared_ptr<sn::StreamingIngestElasticChannel>> channel_result =
      client.GetElasticChannel();
  if (!Ok(channel_result, "GetElasticChannel")) return 1;
  std::shared_ptr<sn::StreamingIngestElasticChannel> channel = *channel_result;

  std::mutex mu;
  std::condition_variable cv;
  std::map<int, std::string> pending;
  std::map<int, std::pair<std::string, std::string>> failed;
  bool submitted = false;

  // Register handlers before appending so every append is reported to one of them.
  // Handlers must not capture the channel's shared_ptr.
  if (!Ok(channel->SetSuccessHandler([&mu, &cv, &pending, &submitted](
              const sn::SuccessDetail& detail) {
            std::lock_guard<std::mutex> lock(mu);
            for (const sn::AppendToken& token : detail.append_tokens()) {
              // Durably acknowledged (not yet queryable). Release any local state for this row.
              pending.erase(std::any_cast<int>(token));
            }
            if (submitted && pending.empty()) cv.notify_one();
          }),
          "SetSuccessHandler")) {
    return 1;
  }
  if (!Ok(channel->SetErrorHandler([&mu, &cv, &pending, &failed, &submitted](
              const sn::ErrorDetail& detail) {
            std::lock_guard<std::mutex> lock(mu);
            for (const sn::AppendToken& token : detail.append_tokens()) {
              int event_id = std::any_cast<int>(token);
              // Keep the row and its error for recovery. Don't retry from the handler.
              auto it = pending.find(event_id);
              std::string row = it != pending.end() ? std::move(it->second) : "";
              if (it != pending.end()) pending.erase(it);
              failed.emplace(event_id, std::make_pair(std::move(row), detail.error().message()));
            }
            if (submitted && pending.empty()) cv.notify_one();
          }),
          "SetErrorHandler")) {
    return 1;
  }

  for (int event_id = 1; event_id <= kRowCount; ++event_id) {
    // Replace sample values with source data; keys match the target columns.
    const std::string id = std::to_string(event_id);
    const std::string row = R"({"c1": )" + id + R"(, "c2": ")" + id +
                            R"(", "ts": ")" + Now() + R"("})";
    {
      std::lock_guard<std::mutex> lock(mu);
      pending.emplace(event_id, row);  // Track the row before a callback can arrive.
    }
    // The append token is returned in the handler and stays in memory until then,
    // so keep it small (or pass the row itself if you want it back on failure).
    if (!Ok(channel->AppendRow(row, event_id), "AppendRow")) {
      client.Close(/*wait_for_flush=*/false, std::chrono::seconds(0));
      return 1;
    }
  }

  // Wait until a handler has reported every row. A slow ack is not a failed append.
  {
    std::unique_lock<std::mutex> lock(mu);
    submitted = true;
    cv.wait(lock, [&] { return pending.empty(); });
  }

  bool complete = failed.empty();
  for (const auto& [event_id, entry] : failed) {
    std::cerr << "Append " << event_id << " failed: " << entry.second << "\n";
  }
  if (complete) {
    std::cout << "Durably acknowledged " << kRowCount
              << " rows. Check table contents separately.\n";
  }

  // Always release resources. On failure, retain unconfirmed source data for recovery.
  // Close before the local callback state goes out of scope.
  complete = Ok(client.Close(/*wait_for_flush=*/false, std::chrono::seconds(0)), "Close client") &&
             complete;
  return complete ? 0 : 1;
}
