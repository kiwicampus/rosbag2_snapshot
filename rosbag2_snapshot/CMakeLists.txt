cmake_minimum_required(VERSION 3.5)
project(rosbag2_snapshot)

# Default to C99
if(NOT CMAKE_C_STANDARD)
  set(CMAKE_C_STANDARD 99)
endif()

# Default to C++17
if(NOT CMAKE_CXX_STANDARD)
  set(CMAKE_CXX_STANDARD 17)
endif()

# find dependencies
find_package(ament_cmake REQUIRED)
find_package(rosbag2_cpp REQUIRED)
find_package(rosbag2_compression REQUIRED)
find_package(rosbag2_compression_zstd REQUIRED)
find_package(rclcpp REQUIRED)
find_package(rclcpp_action REQUIRED)
find_package(rclcpp_components REQUIRED)
find_package(rmw REQUIRED)
find_package(std_srvs REQUIRED)
find_package(rosbag2_snapshot_msgs REQUIRED)
find_package(sensor_msgs REQUIRED)
find_package(OpenCV REQUIRED)
find_package(cv_bridge REQUIRED)
find_package(rosidl_typesupport_introspection_cpp REQUIRED)
find_package(visualization_msgs REQUIRED)
find_package(rosbag2_transport REQUIRED)
find_package(rosbag2_storage REQUIRED)

# rosbag2 0.26 (Jazzy) moved Rosbag2QoS from rosbag2_transport to
# rosbag2_storage, renamed SerializedBagMessage::time_stamp to recv_timestamp
# and turned TopicMetadata::offered_qos_profiles into std::vector<rclcpp::QoS>.
# Iron ships rosbag2 0.22.
if(rosbag2_storage_VERSION VERSION_GREATER_EQUAL "0.26.0")
  set(ROSBAG2_SNAPSHOT_JAZZY_API TRUE)
else()
  set(ROSBAG2_SNAPSHOT_JAZZY_API FALSE)
endif()
message(STATUS "rosbag2_snapshot: rosbag2_storage ${rosbag2_storage_VERSION}, Jazzy API: ${ROSBAG2_SNAPSHOT_JAZZY_API}")
find_package(yaml-cpp REQUIRED)

if(FFMPEG_PKGCONFIG)
  set(ENV{PKG_CONFIG_PATH} "${FFMPEG_PKGCONFIG}:$ENV{PKG_CONFIG_PATH}")
endif()
find_package(PkgConfig REQUIRED)

# H264 image compression needs foxglove_msgs (FFMPEGEncoder's output type) and
# the FFmpeg libraries; it is enabled only when both are found. JPG/PNG
# compression (OpenCV/cv_bridge) is always available.
find_package(foxglove_msgs QUIET)
pkg_check_modules(LIBAV QUIET IMPORTED_TARGET
    libavcodec
    libswresample
    libswscale
    libavutil
  )
if(foxglove_msgs_FOUND AND LIBAV_FOUND)
  set(ROSBAG2_SNAPSHOT_HAVE_H264 TRUE)
else()
  set(ROSBAG2_SNAPSHOT_HAVE_H264 FALSE)
  message(WARNING "rosbag2_snapshot: foxglove_msgs and/or FFmpeg not found; "
                   "building without H264 image compression (JPG/PNG still available)")
endif()

# Cloudini PointCloud2 compression needs cloudini_lib and point_cloud_interfaces
# (CompressedPointCloud2); it is enabled only when both are found.
find_package(cloudini_lib QUIET)
find_package(point_cloud_interfaces QUIET)
if(cloudini_lib_FOUND AND point_cloud_interfaces_FOUND)
  set(ROSBAG2_SNAPSHOT_HAVE_CLOUDINI TRUE)
else()
  set(ROSBAG2_SNAPSHOT_HAVE_CLOUDINI FALSE)
  message(WARNING "rosbag2_snapshot: cloudini_lib and/or point_cloud_interfaces not found; "
                  "building without cloudini PointCloud2 compression")
endif()

# Buffering shm_ros/msg/ShmImage topics (frames read from shared memory) needs
# shm_ros; it is enabled only when shm_ros is found.
find_package(shm_ros QUIET)
if(shm_ros_FOUND)
  set(ROSBAG2_SNAPSHOT_HAVE_SHM_ROS TRUE)
else()
  set(ROSBAG2_SNAPSHOT_HAVE_SHM_ROS FALSE)
  message(WARNING "rosbag2_snapshot: shm_ros not found; "
                  "building without shm_ros/msg/ShmImage buffering")
endif()

include_directories(
  include
)

set(DEPENDENCIES
  rosbag2_cpp
  rosbag2_compression
  rosbag2_compression_zstd
  rclcpp
  rclcpp_action
  rclcpp_components
  rmw
  std_srvs
  rosbag2_snapshot_msgs
  sensor_msgs
  OpenCV
  cv_bridge
  rosidl_typesupport_introspection_cpp
  visualization_msgs
  rosbag2_transport
  rosbag2_storage
)
if(ROSBAG2_SNAPSHOT_HAVE_H264)
  list(APPEND DEPENDENCIES foxglove_msgs)
endif()
if(ROSBAG2_SNAPSHOT_HAVE_CLOUDINI)
  list(APPEND DEPENDENCIES point_cloud_interfaces)
endif()
if(ROSBAG2_SNAPSHOT_HAVE_SHM_ROS)
  list(APPEND DEPENDENCIES shm_ros)
endif()

set(executable_name snapshotter)
set(library_name ${executable_name}_core)

add_library(${library_name} SHARED
  include/rosbag2_snapshot/snapshotter.hpp
  src/snapshotter.cpp
  src/capture_profiles.cpp
  src/topic_resolver.cpp
)

add_executable(${executable_name}
  src/main.cpp
)

target_link_libraries(${library_name} yaml-cpp)
target_link_libraries(${executable_name} ${library_name})

if(ROSBAG2_SNAPSHOT_HAVE_H264)
  add_library(encoder SHARED
    src/ffmpeg_encoding/ffmpeg_encoder.cpp
    src/ffmpeg_encoding/tdiff.cpp
    src/ffmpeg_encoding/utils.cpp
  )
  ament_target_dependencies(encoder ${DEPENDENCIES})
  target_link_libraries(${library_name} PkgConfig::LIBAV encoder)
  target_link_libraries(${executable_name} PkgConfig::LIBAV encoder)
  install(TARGETS encoder
    ARCHIVE DESTINATION lib
    LIBRARY DESTINATION lib
    RUNTIME DESTINATION bin
  )
endif()

if(ROSBAG2_SNAPSHOT_HAVE_CLOUDINI)
  target_link_libraries(${library_name} cloudini_lib::cloudini_lib)
endif()

target_compile_definitions(${library_name} PUBLIC
  $<$<BOOL:${ROSBAG2_SNAPSHOT_HAVE_H264}>:ROSBAG2_SNAPSHOT_HAVE_H264>
  $<$<BOOL:${ROSBAG2_SNAPSHOT_HAVE_CLOUDINI}>:ROSBAG2_SNAPSHOT_HAVE_CLOUDINI>
  $<$<BOOL:${ROSBAG2_SNAPSHOT_HAVE_SHM_ROS}>:ROSBAG2_SNAPSHOT_HAVE_SHM_ROS>
  $<$<BOOL:${ROSBAG2_SNAPSHOT_JAZZY_API}>:ROSBAG2_SNAPSHOT_JAZZY_API>
)

ament_target_dependencies(${library_name}
  ${DEPENDENCIES}
)
ament_target_dependencies(${executable_name}
  ${DEPENDENCIES}
)

# Declare rosbag2_snapshot node component
rclcpp_components_register_nodes(${library_name} "rosbag2_snapshot::Snapshotter")

install(TARGETS ${library_name}
  ARCHIVE DESTINATION lib
  LIBRARY DESTINATION lib
  RUNTIME DESTINATION bin
)

install(TARGETS ${executable_name}
  DESTINATION lib/${PROJECT_NAME}
)

if(BUILD_TESTING)
  find_package(ament_cmake_gtest REQUIRED)
  ament_add_gtest(test_capture_profiles
    test/test_capture_profiles.cpp
    src/capture_profiles.cpp
  )
  target_include_directories(test_capture_profiles PRIVATE include)
  target_link_libraries(test_capture_profiles yaml-cpp)

  # Pure/ROS-free, exercises only staging_path.hpp.
  ament_add_gtest(test_staging_path
    test/test_staging_path.cpp
  )
  target_include_directories(test_staging_path PRIVATE include)

  # Pure/ROS-free, exercises only capture_content.hpp.
  ament_add_gtest(test_capture_content
    test/test_capture_content.cpp
  )
  target_include_directories(test_capture_content PRIVATE include)

  # Pure/ROS-free, exercises only forward_capture.hpp.
  ament_add_gtest(test_forward_capture
    test/test_forward_capture.cpp
  )
  target_include_directories(test_forward_capture PRIVATE include)

  # Pure/ROS-free, exercises only timestamp_override.hpp.
  ament_add_gtest(test_timestamp_override
    test/test_timestamp_override.cpp
  )
  target_include_directories(test_timestamp_override PRIVATE include)

  # Pure/ROS-free, exercises only shared_memory_budget.hpp.
  ament_add_gtest(test_shared_memory_budget
    test/test_shared_memory_budget.cpp
  )
  target_include_directories(test_shared_memory_budget PRIVATE include)

  # Pure/ROS-free, exercises only accepted_filename.hpp.
  ament_add_gtest(test_accepted_filename
    test/test_accepted_filename.cpp
  )
  target_include_directories(test_accepted_filename PRIVATE include)

  ament_add_gtest(test_profile_topic_details
    test/test_profile_topic_details.cpp
  )
  target_include_directories(test_profile_topic_details PRIVATE include)
  ament_target_dependencies(test_profile_topic_details rosbag2_snapshot_msgs)

  ament_add_gtest(test_forward_follow
    test/test_forward_follow.cpp
  )
  target_include_directories(test_forward_follow PRIVATE include)
  target_link_libraries(test_forward_follow ${library_name})

  ament_add_gtest(test_message_queue_budget
    test/test_message_queue_budget.cpp
  )
  target_include_directories(test_message_queue_budget PRIVATE include)
  target_link_libraries(test_message_queue_budget ${library_name})

  ament_add_gtest(test_compression_override
    test/test_compression_override.cpp
  )
  target_include_directories(test_compression_override PRIVATE include)
  target_link_libraries(test_compression_override ${library_name})

  ament_add_gtest(test_ingest_throttle
    test/test_ingest_throttle.cpp
  )
  target_include_directories(test_ingest_throttle PRIVATE include)
  target_link_libraries(test_ingest_throttle ${library_name})

  if(ROSBAG2_SNAPSHOT_HAVE_H264)
    ament_add_gtest(test_ffmpeg_encoder
      test/test_ffmpeg_encoder.cpp
    )
    target_include_directories(test_ffmpeg_encoder PRIVATE include)
    target_link_libraries(test_ffmpeg_encoder encoder PkgConfig::LIBAV)
    ament_target_dependencies(test_ffmpeg_encoder ${DEPENDENCIES})
  endif()
endif()

ament_package()
